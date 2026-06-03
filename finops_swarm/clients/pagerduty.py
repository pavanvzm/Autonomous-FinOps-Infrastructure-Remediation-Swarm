"""
PagerDuty Events API v2 client for incident escalation.

Used by the TerraformRollbackManager to page on-call SRE when
a rollback fails or state lock escalation is required.

API Reference: https://developer.pagerduty.com/docs/send-alert-event
"""

import logging
import os
from datetime import datetime, timezone
from typing import Optional

import httpx

logger = logging.getLogger(__name__)


class PagerDutyClient:
    """
    Async client for the PagerDuty Events API v2.

    Usage:
        pd = PagerDutyClient()
        await pd.trigger_incident(
            summary="Rollback failed for workspace prod-infra",
            source="finops-swarm",
            severity="critical",
            dedup_key="finops-rollback-abc123",
            custom_details={"workspace_id": "ws-abc123"},
        )
    """

    EVENTS_API_URL = "https://events.pagerduty.com/v2/enqueue"

    def __init__(self, routing_key: Optional[str] = None):
        """
        Args:
            routing_key: PagerDuty Events API v2 integration key.
                Falls back to PD_ROUTING_KEY environment variable.
        """
        self.routing_key = routing_key or os.getenv("PD_ROUTING_KEY", "")

    async def trigger_incident(
        self,
        summary: str,
        source: str = "finops-swarm",
        severity: str = "critical",
        dedup_key: Optional[str] = None,
        custom_details: Optional[dict] = None,
    ) -> dict:
        """
        Trigger a PagerDuty incident alert.

        Args:
            summary: A brief summary of the issue (shown in PD dashboard).
            source: The source of the event (e.g., "finops-swarm-remediation").
            severity: One of "critical", "error", "warning", "info".
            dedup_key: Deduplication key for idempotency. If not provided,
                a UUID-based key will be generated.
            custom_details: Optional dict of additional context.

        Returns:
            The PD API response dict with 'status', 'message', 'dedup_key'.

        Raises:
            RuntimeError: If routing_key is not configured.
            httpx.HTTPError: On API failure.
        """
        if not self.routing_key:
            logger.warning(
                f"PagerDuty not configured (PD_ROUTING_KEY missing). "
                f"Would alert: {summary}"
            )
            return {
                "status": "skipped",
                "message": "PagerDuty not configured",
                "dedup_key": dedup_key or "",
            }

        import uuid
        final_dedup_key = dedup_key or f"finops-{uuid.uuid4().hex[:12]}"

        payload = {
            "routing_key": self.routing_key,
            "event_action": "trigger",
            "dedup_key": final_dedup_key,
            "payload": {
                "summary": summary[:1024],  # PD max length
                "source": source,
                "severity": severity,
                "timestamp": datetime.now(timezone.utc).isoformat(),
            },
        }

        if custom_details:
            payload["payload"]["custom_details"] = custom_details

        async with httpx.AsyncClient() as client:
            response = await client.post(
                self.EVENTS_API_URL,
                json=payload,
                timeout=10.0,
            )
            response.raise_for_status()
            result = response.json()

            logger.info(
                f"PagerDuty alert triggered: {summary[:80]}... "
                f"(dedup_key={final_dedup_key})"
            )
            return result

    async def resolve_incident(self, dedup_key: str) -> dict:
        """
        Resolve a previously triggered incident.

        Args:
            dedup_key: The dedup_key used when triggering the incident.

        Returns:
            The PD API response dict.
        """
        if not self.routing_key:
            return {"status": "skipped", "message": "PagerDuty not configured"}

        payload = {
            "routing_key": self.routing_key,
            "event_action": "resolve",
            "dedup_key": dedup_key,
        }

        async with httpx.AsyncClient() as client:
            response = await client.post(
                self.EVENTS_API_URL,
                json=payload,
                timeout=10.0,
            )
            response.raise_for_status()
            result = response.json()
            logger.info(f"PagerDuty incident resolved: {dedup_key}")
            return result

    async def acknowledge_incident(self, dedup_key: str) -> dict:
        """
        Acknowledge a triggered incident (silences further notifications).

        Args:
            dedup_key: The dedup_key used when triggering the incident.
        """
        if not self.routing_key:
            return {"status": "skipped", "message": "PagerDuty not configured"}

        payload = {
            "routing_key": self.routing_key,
            "event_action": "acknowledge",
            "dedup_key": dedup_key,
        }

        async with httpx.AsyncClient() as client:
            response = await client.post(
                self.EVENTS_API_URL,
                json=payload,
                timeout=10.0,
            )
            response.raise_for_status()
            return response.json()
