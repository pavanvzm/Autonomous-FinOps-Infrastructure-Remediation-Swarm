"""
TerraformRollbackManager: Production-grade rollback for Terraform changes.

Implements the Saga pattern for compensating transactions:
  1. BEFORE apply: snapshot the current Terraform state to S3
  2. ON FAILURE: restore the snapshot as the new state, then run `terraform apply`
  3. If state is locked: retry with backoff, then escalate to PagerDuty

TFC API integration uses httpx for async HTTP calls with Bearer token auth.

Design principles:
  - Every apply stores a recoverable snapshot
  - Snapshots retained for 90 days (S3 lifecycle)
  - State lock escalation with exponential backoff
  - PagerDuty alert on catastrophic failure
"""

import asyncio
import hashlib
import json
import logging
import os
from datetime import datetime, timezone
from typing import Optional

import boto3
import httpx

from finops_swarm.clients.pagerduty import PagerDutyClient

logger = logging.getLogger(__name__)


# ═══════════════════════════════════════════════════════════════
#  Configuration
# ═══════════════════════════════════════════════════════════════


STATE_SNAPSHOT_BUCKET = os.getenv(
    "TF_STATE_SNAPSHOT_BUCKET", "finops-swarm-terraform-snapshots"
)
SNAPSHOT_EXPIRY_DAYS = int(os.getenv("TF_SNAPSHOT_EXPIRY_DAYS", "90"))
TFC_HOST = os.getenv("TFC_HOST", "app.terraform.io")
TFC_TOKEN = os.getenv("TFC_USER_TOKEN", "")

STATE_LOCK_RETRY_COUNT = 5
STATE_LOCK_BASE_DELAY_SECONDS = 30
TERRAFORM_APPLY_TIMEOUT_MINUTES = 30


# ═══════════════════════════════════════════════════════════════
#  TerraformRollbackManager
# ═══════════════════════════════════════════════════════════════


class TerraformRollbackError(Exception):
    """Raised when the rollback process itself fails."""


class StateLockError(TerraformRollbackError):
    """Raised when Terraform state is locked and cannot be written."""


class TerraformRollbackManager:
    """
    Manages rollback for Terraform changes using state snapshots.

    The rollback process:
      1. capture_snapshot() — called BEFORE any terraform apply.
         Reads the current TFC state, filters to affected resources,
         and uploads to S3 with server-side encryption.
      2. rollback_to_snapshot() — called AFTER a failed apply.
         Downloads the snapshot from S3, writes it back to TFC as
         a new state version, then runs terraform apply to reconcile.
      3. If state is locked during rollback, retries with exponential
         backoff (30s, 60s, 90s, 120s, 150s) before escalating to PD.

    Usage:
        mgr = TerraformRollbackManager()
        snapshot_key = await mgr.capture_snapshot(
            workspace_id="ws-abc123",
            resource_addresses=["aws_instance.web[0]"],
            correlation_id="corr-abc-123",
        )
        # ... terraform apply ...
        result = await mgr.rollback_to_snapshot(
            snapshot_key=snapshot_key,
            workspace_id="ws-abc123",
        )
    """

    def __init__(
        self,
        bucket: Optional[str] = None,
        tfc_host: Optional[str] = None,
        tfc_token: Optional[str] = None,
        pagerduty_client: Optional[PagerDutyClient] = None,
    ):
        self.bucket = bucket or STATE_SNAPSHOT_BUCKET
        self.tfc_host = tfc_host or TFC_HOST
        self.tfc_token = tfc_token or TFC_TOKEN
        self.pd = pagerduty_client or PagerDutyClient()

        # Lazy-initialized boto3 S3 client
        self._s3 = None

    def _get_s3(self):
        """Lazy S3 client initialization (avoids AWS creds requirement in tests)."""
        if self._s3 is None:
            self._s3 = boto3.client("s3")
        return self._s3

    # ═══════════════════════════════════════════════════════════
    #  Public API
    # ═══════════════════════════════════════════════════════════

    async def capture_snapshot(
        self,
        workspace_id: str,
        resource_addresses: list[str],
        correlation_id: str,
    ) -> str:
        """
        Snapshot the current Terraform state for the given resources.

        Steps:
          1. Fetch current state from TFC API
          2. Filter to only the resource addresses we're changing
          3. Upload the filtered snapshot to S3 with SSE

        Args:
            workspace_id: TFC workspace ID (e.g., "ws-abc123").
            resource_addresses: Terraform resource addresses to capture.
            correlation_id: UUID for traceability across the pipeline.

        Returns:
            The S3 key of the snapshot (e.g., "snapshots/ws-abc123/corr-xxx.json").

        Raises:
            TerraformRollbackError: If state fetch or S3 upload fails.
        """
        logger.info(
            f"Capturing Terraform state snapshot for workspace {workspace_id} "
            f"({len(resource_addresses)} resources)"
        )

        try:
            tf_state = await self._read_terraform_state(workspace_id)
        except Exception as e:
            raise TerraformRollbackError(
                f"Failed to read Terraform state for {workspace_id}: {e}"
            ) from e

        # Filter to only the resources we're modifying
        all_resources = tf_state.get("resources", [])
        filtered_resources = [
            res for res in all_resources
            if res.get("address") in resource_addresses
        ]

        snapshot = {
            "captured_at": datetime.now(timezone.utc).isoformat(),
            "correlation_id": correlation_id,
            "workspace_id": workspace_id,
            "serial": tf_state.get("serial", 1),
            "lineage": tf_state.get("lineage", ""),
            "resources": filtered_resources,
        }

        ts = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
        key = f"snapshots/{workspace_id}/{correlation_id}-{ts}.json"

        try:
            s3 = self._get_s3()
            # Use a sync-to-async wrapper for boto3
            await asyncio.to_thread(
                s3.put_object,
                Bucket=self.bucket,
                Key=key,
                Body=json.dumps(snapshot, indent=2).encode("utf-8"),
                ContentType="application/json",
                ServerSideEncryption="AES256",
            )

            logger.info(f"State snapshot saved to s3://{self.bucket}/{key}")
            return key

        except Exception as e:
            raise TerraformRollbackError(
                f"Failed to upload snapshot to S3: {e}"
            ) from e

    async def rollback_to_snapshot(
        self,
        snapshot_key: str,
        workspace_id: str,
    ) -> dict:
        """
        Rollback Terraform state to a previous snapshot.

        Steps:
          1. Download snapshot from S3
          2. Try to write snapshot as new TFC state version
          3. If state is locked, retry with exponential backoff
          4. If lock persists after 5 retries, escalate to PagerDuty
          5. Run terraform apply to reconcile real infrastructure
          6. Return the result

        Args:
            snapshot_key: S3 key of the snapshot to restore.
            workspace_id: TFC workspace ID.

        Returns:
            dict with keys:
                - success: bool
                - error: Optional[str]
                - rollback_triggered: bool
                - pd_escalated: bool
        """
        logger.info(
            f"Rolling back workspace {workspace_id} to snapshot {snapshot_key}"
        )

        # ── Step 1: Download snapshot from S3 ──────────────
        try:
            snapshot = await self._download_snapshot(snapshot_key)
        except Exception as e:
            await self._escalate_to_pagerduty(
                f"Failed to download snapshot {snapshot_key}: {e}",
                workspace_id=workspace_id,
            )
            return {
                "success": False,
                "error": f"Snapshot download failed: {e}",
                "rollback_triggered": False,
                "pd_escalated": True,
            }

        # ── Step 2-3: Write state with lock retry ──────────
        try:
            await self._write_state_with_retry(workspace_id, snapshot)
        except StateLockError as e:
            await self._escalate_to_pagerduty(
                f"State lock escalation for {workspace_id}: {e}",
                workspace_id=workspace_id,
                dedup_key=f"state-lock-{workspace_id}",
            )
            return {
                "success": False,
                "error": f"State lock escalation: {e}",
                "rollback_triggered": False,
                "pd_escalated": True,
            }
        except Exception as e:
            await self._escalate_to_pagerduty(
                f"Failed to write state for {workspace_id}: {e}",
                workspace_id=workspace_id,
            )
            return {
                "success": False,
                "error": f"State write failed: {e}",
                "rollback_triggered": False,
                "pd_escalated": True,
            }

        # ── Step 5: Run terraform apply to reconcile ───────
        try:
            apply_result = await self.run_terraform_apply(workspace_id)
            if apply_result["success"]:
                logger.info(f"Rollback completed successfully for {workspace_id}")
                return {
                    "success": True,
                    "error": None,
                    "rollback_triggered": True,
                    "pd_escalated": False,
                    "run_id": apply_result.get("run_id"),
                }
            else:
                await self._escalate_to_pagerduty(
                    f"Rollback apply failed for {workspace_id}: {apply_result.get('error')}",
                    workspace_id=workspace_id,
                )
                return {
                    "success": False,
                    "error": apply_result.get("error"),
                    "rollback_triggered": True,
                    "pd_escalated": True,
                }
        except Exception as e:
            await self._escalate_to_pagerduty(
                f"Rollback apply error for {workspace_id}: {e}",
                workspace_id=workspace_id,
            )
            return {
                "success": False,
                "error": str(e),
                "rollback_triggered": True,
                "pd_escalated": True,
            }

    # ═══════════════════════════════════════════════════════════
    #  Internal: S3
    # ═══════════════════════════════════════════════════════════

    async def _download_snapshot(self, key: str) -> dict:
        """Download and parse a snapshot from S3."""
        s3 = self._get_s3()

        def _get():
            return s3.get_object(Bucket=self.bucket, Key=key)

        response = await asyncio.to_thread(_get)
        body = response["Body"].read()
        return json.loads(body)

    # ═══════════════════════════════════════════════════════════
    #  Internal: TFC API
    # ═══════════════════════════════════════════════════════════

    async def _tfc_get(self, path: str) -> dict:
        """Make an authenticated GET request to the TFC API."""
        async with httpx.AsyncClient() as client:
            response = await client.get(
                f"https://{self.tfc_host}/api/v2{path}",
                headers=self._tfc_headers(),
                timeout=30.0,
            )
            response.raise_for_status()
            return response.json()

    async def _tfc_post(self, path: str, json_body: dict) -> dict:
        """Make an authenticated POST request to the TFC API."""
        async with httpx.AsyncClient() as client:
            response = await client.post(
                f"https://{self.tfc_host}/api/v2{path}",
                headers=self._tfc_headers(),
                json=json_body,
                timeout=30.0,
            )
            response.raise_for_status()
            return response.json()

    def _tfc_headers(self) -> dict[str, str]:
        """Build authenticated headers for TFC API."""
        if not self.tfc_token:
            raise RuntimeError(
                "TFC_USER_TOKEN environment variable is not set. "
                "Cannot authenticate to Terraform Cloud API."
            )
        return {
            "Authorization": f"Bearer {self.tfc_token}",
            "Content-Type": "application/vnd.api+json",
        }

    async def _read_terraform_state(self, workspace_id: str) -> dict:
        """
        Read current Terraform state from TFC API.

        TFC API Flow:
          1. GET /workspaces/:workspace_id/current-state-version
             → Returns state version metadata with download URL
          2. GET the download URL
             → Returns the raw state JSON
        """
        # Step 1: Get current state version
        state_ver = await self._tfc_get(
            f"/workspaces/{workspace_id}/current-state-version"
        )
        attributes = state_ver.get("data", {}).get("attributes", {})

        # Step 2: Download the actual state from the hosted URL
        download_url = attributes.get("hosted-json-state-download-url")
        if not download_url:
            download_url = attributes.get("hosted-state-download-url")
        if not download_url:
            # If there's no current state, return an empty state
            logger.warning(f"No current state found for workspace {workspace_id}")
            return {
                "version": 4,
                "serial": 1,
                "lineage": "",
                "resources": [],
            }

        async with httpx.AsyncClient() as client:
            resp = await client.get(download_url, timeout=30.0)
            resp.raise_for_status()
            return resp.json()

    async def _write_terraform_state(self, workspace_id: str, state: dict) -> None:
        """
        Write Terraform state via TFC API.

        TFC API Flow:
          1. POST /workspaces/:workspace_id/state-versions
             → Creates a new state version record
             → Returns a hosted-json-state-upload-url in the response
          2. PUT the state JSON to the upload URL
        """
        # Serialize state to JSON and compute MD5 hash
        state_json_str = json.dumps(state)
        md5_hash = hashlib.md5(state_json_str.encode("utf-8")).hexdigest()

        # Step 1: Create state version record with MD5 checksum
        response = await self._tfc_post(
            f"/workspaces/{workspace_id}/state-versions",
            {
                "data": {
                    "type": "state-versions",
                    "attributes": {
                        "serial": state.get("serial", 1),
                        "md5": md5_hash,
                        "lineage": state.get("lineage", ""),
                    },
                }
            },
        )

        # Step 2: Upload the actual state JSON body
        upload_url = (
            response.get("data", {})
            .get("attributes", {})
            .get("hosted-json-state-upload-url")
        )
        if upload_url:
            async with httpx.AsyncClient() as client:
                upload_resp = await client.put(
                    upload_url,
                    content=state_json_str.encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    timeout=30.0,
                )
                upload_resp.raise_for_status()

        logger.info(f"State version created for workspace {workspace_id}")

    async def run_terraform_apply(self, workspace_id: str) -> dict:
        """
        Create and confirm a Terraform run via TFC API.

        Returns:
            dict with 'success', 'run_id', optionally 'error'.
        """
        # Step 1: Create a new run
        run = await self._tfc_post(
            "/runs",
            {
                "data": {
                    "type": "runs",
                    "attributes": {
                        "is-destroy": False,
                        "message": (
                            f"FinOps Swarm rollback — "
                            f"{datetime.now(timezone.utc).isoformat()}"
                        ),
                    },
                    "relationships": {
                        "workspace": {
                            "data": {"type": "workspaces", "id": workspace_id}
                        }
                    },
                }
            },
        )
        run_id = run.get("data", {}).get("id", "")

        # Step 2: Confirm the apply immediately
        async with httpx.AsyncClient() as client:
            apply_resp = await client.post(
                f"https://{self.tfc_host}/api/v2/runs/{run_id}/actions/apply",
                headers=self._tfc_headers(),
                json={"comment": "Auto-approved: FinOps Swarm rollback"},
                timeout=15.0,
            )
            apply_resp.raise_for_status()

        # Step 3: Poll for completion
        poll_interval = 10  # seconds
        max_polls = (TERRAFORM_APPLY_TIMEOUT_MINUTES * 60) // poll_interval

        for _ in range(max_polls):
            await asyncio.sleep(poll_interval)
            status_resp = await self._tfc_get(f"/runs/{run_id}")
            status = (
                status_resp.get("data", {})
                .get("attributes", {})
                .get("status", "")
            )

            if status == "applied":
                logger.info(f"Terraform run {run_id} completed successfully")
                return {"success": True, "run_id": run_id}
            elif status in ("errored", "discarded", "canceled"):
                error_msg = f"Terraform run {status}: {run_id}"
                logger.error(error_msg)
                return {"success": False, "error": error_msg, "run_id": run_id}
            elif status in ("planning", "applying", "pending", "plan queued",
                           "apply queued", "confirmed", "planned", "cost_estimating"):
                # Still in progress — continue polling
                continue
            else:
                logger.debug(f"Run {run_id} status: {status}")

        # Timeout
        return {
            "success": False,
            "error": f"Apply timed out after {TERRAFORM_APPLY_TIMEOUT_MINUTES} min",
            "run_id": run_id,
        }

    # ═══════════════════════════════════════════════════════════
    #  Internal: Lock Retry
    # ═══════════════════════════════════════════════════════════

    async def _write_state_with_retry(
        self, workspace_id: str, state: dict
    ) -> None:
        """
        Write Terraform state with exponential backoff on lock conflicts.

        Retries for STATE_LOCK_RETRY_COUNT attempts with delays of
        30s, 60s, 90s, 120s, 150s.
        """
        last_exception: Optional[Exception] = None

        for attempt in range(STATE_LOCK_RETRY_COUNT):
            try:
                await self._write_terraform_state(workspace_id, state)
                return  # Success
            except httpx.HTTPStatusError as e:
                if e.response.status_code == 409:
                    # Conflict — state is locked
                    last_exception = StateLockError(
                        f"State locked for workspace {workspace_id} "
                        f"(attempt {attempt + 1}/{STATE_LOCK_RETRY_COUNT})"
                    )
                    delay = STATE_LOCK_BASE_DELAY_SECONDS * (attempt + 1)
                    logger.warning(
                        f"State locked, retrying in {delay}s "
                        f"({attempt + 1}/{STATE_LOCK_RETRY_COUNT})"
                    )
                    await asyncio.sleep(delay)
                else:
                    # Non-retryable HTTP error
                    raise
            except StateLockError:
                raise  # Already wrapped
            except Exception as e:
                last_exception = e
                break  # Non-retryable error

        # All retries exhausted
        raise StateLockError(
            f"State lock escalation: Could not write state after "
            f"{STATE_LOCK_RETRY_COUNT} attempts for workspace {workspace_id}. "
            f"Last error: {last_exception}"
        ) from last_exception

    # ═══════════════════════════════════════════════════════════
    #  Internal: PagerDuty Escalation
    # ═══════════════════════════════════════════════════════════

    async def _escalate_to_pagerduty(
        self,
        message: str,
        workspace_id: str = "",
        dedup_key: Optional[str] = None,
    ) -> None:
        """
        Escalate a critical failure to the on-call SRE via PagerDuty.
        """
        final_dedup_key = dedup_key or f"finops-rollback-{workspace_id or 'unknown'}"

        await self.pd.trigger_incident(
            summary=f"[FinOps Swarm] {message}",
            source="finops-swarm-remediation",
            severity="critical",
            dedup_key=final_dedup_key,
            custom_details={
                "workspace_id": workspace_id,
                "component": "terraform_rollback",
            },
        )
