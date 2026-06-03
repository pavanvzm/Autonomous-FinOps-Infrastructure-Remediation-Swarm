"""
Tests for the TerraformRollbackManager class.

Tests cover:
  - S3 snapshot capture and download
  - TFC API state read/write
  - Terraform run creation, confirmation, and polling
  - State lock retry with escalation
  - PagerDuty escalation on catastrophic failure
  - Full rollback lifecycle (happy path and failure modes)
"""

import json
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from finops_swarm.clients.terraform_rollback import (
    TerraformRollbackManager,
    TerraformRollbackError,
    StateLockError,
)


# ═══════════════════════════════════════════════════════════════
#  Fixtures
# ═══════════════════════════════════════════════════════════════


@pytest.fixture
def rollback_mgr():
    """A TerraformRollbackManager with no external dependencies mocked at class level."""
    return TerraformRollbackManager(
        bucket="test-snapshots-bucket",
        tfc_host="app.terraform.io",
        tfc_token="test-token-abc",
        pagerduty_client=MagicMock(),
    )


@pytest.fixture
def sample_tf_state() -> dict:
    """A simplified Terraform state snapshot."""
    return {
        "version": 4,
        "serial": 42,
        "lineage": "abc-def-ghi",
        "resources": [
            {
                "address": "aws_instance.web[0]",
                "type": "aws_instance",
                "name": "web",
                "values": {
                    "instance_type": "m5.xlarge",
                    "ami": "ami-12345",
                },
            },
            {
                "address": "aws_instance.web[1]",
                "type": "aws_instance",
                "name": "web",
                "values": {
                    "instance_type": "m5.xlarge",
                    "ami": "ami-12345",
                },
            },
            {
                "address": "aws_security_group.web_sg",
                "type": "aws_security_group",
                "name": "web_sg",
                "values": {},
            },
        ],
    }


@pytest.fixture
def sample_snapshot_key() -> str:
    return "snapshots/ws-abc123/corr-def-456-20260101120000.json"


# ═══════════════════════════════════════════════════════════════
#  Tests: Snapshot Capture
# ═══════════════════════════════════════════════════════════════


class TestCaptureSnapshot:
    """Tests for TerraformRollbackManager.capture_snapshot()."""

    @pytest.mark.asyncio
    async def test_captures_and_filters_resources(self, rollback_mgr, sample_tf_state):
        """Should fetch state, filter to specified resources, and upload to S3."""
        # Mock TFC state read
        rollback_mgr._read_terraform_state = AsyncMock(return_value=sample_tf_state)

        # Mock S3
        mock_s3 = MagicMock()
        rollback_mgr._s3 = mock_s3

        result_key = await rollback_mgr.capture_snapshot(
            workspace_id="ws-abc123",
            resource_addresses=["aws_instance.web[0]", "aws_instance.web[1]"],
            correlation_id="corr-def-456",
        )

        # Verify key format
        assert result_key.startswith("snapshots/ws-abc123/corr-def-456-")
        assert result_key.endswith(".json")

        # Verify S3 upload was called with correct params
        mock_s3.put_object.assert_called_once()
        call_kwargs = mock_s3.put_object.call_args[1]
        assert call_kwargs["Bucket"] == "test-snapshots-bucket"
        assert call_kwargs["Key"] == result_key
        assert call_kwargs["ServerSideEncryption"] == "AES256"

        # Verify snapshot content (only EC2 instances, not security group)
        body = json.loads(call_kwargs["Body"].decode("utf-8"))
        assert body["serial"] == 42
        assert body["correlation_id"] == "corr-def-456"
        assert len(body["resources"]) == 2  # Only the two EC2 instances
        assert body["resources"][0]["address"] == "aws_instance.web[0]"
        assert body["resources"][1]["address"] == "aws_instance.web[1]"

    @pytest.mark.asyncio
    async def test_raises_on_state_read_failure(self, rollback_mgr):
        """Should raise TerraformRollbackError if state read fails."""
        rollback_mgr._read_terraform_state = AsyncMock(
            side_effect=httpx.HTTPStatusError(
                "403 Forbidden",
                request=MagicMock(),
                response=MagicMock(status_code=403),
            )
        )

        with pytest.raises(TerraformRollbackError, match="Failed to read Terraform state"):
            await rollback_mgr.capture_snapshot(
                workspace_id="ws-abc123",
                resource_addresses=["aws_instance.web[0]"],
                correlation_id="corr-xyz",
            )

    @pytest.mark.asyncio
    async def test_raises_on_s3_upload_failure(self, rollback_mgr, sample_tf_state):
        """Should raise TerraformRollbackError if S3 upload fails."""
        rollback_mgr._read_terraform_state = AsyncMock(return_value=sample_tf_state)
        mock_s3 = MagicMock()
        mock_s3.put_object.side_effect = Exception("S3 service unavailable")
        rollback_mgr._s3 = mock_s3

        with pytest.raises(TerraformRollbackError, match="Failed to upload snapshot"):
            await rollback_mgr.capture_snapshot(
                workspace_id="ws-abc123",
                resource_addresses=["aws_instance.web[0]"],
                correlation_id="corr-xyz",
            )


# ═══════════════════════════════════════════════════════════════
#  Tests: Rollback to Snapshot
# ═══════════════════════════════════════════════════════════════


class TestRollbackToSnapshot:
    """Tests for TerraformRollbackManager.rollback_to_snapshot()."""

    @pytest.mark.asyncio
    async def test_happy_path_full_rollback(
        self, rollback_mgr, sample_snapshot_key, sample_tf_state
    ):
        """Should download snapshot, write state, run apply, return success."""
        # Mock S3 download
        mock_s3 = MagicMock()
        mock_s3.get_object.return_value = {
            "Body": MagicMock(read=MagicMock(return_value=json.dumps(sample_tf_state).encode("utf-8")))
        }
        rollback_mgr._s3 = mock_s3

        # Mock state write
        rollback_mgr._write_state_with_retry = AsyncMock()

        # Mock terraform apply success
        rollback_mgr.run_terraform_apply = AsyncMock(
            return_value={"success": True, "run_id": "run-abc123"}
        )

        result = await rollback_mgr.rollback_to_snapshot(
            snapshot_key=sample_snapshot_key,
            workspace_id="ws-abc123",
        )

        assert result["success"] is True
        assert result["rollback_triggered"] is True
        assert result["pd_escalated"] is False
        assert result["error"] is None
        assert result["run_id"] == "run-abc123"

        # Verify the flow
        rollback_mgr._write_state_with_retry.assert_called_once_with(
            "ws-abc123", sample_tf_state
        )
        rollback_mgr.run_terraform_apply.assert_called_once_with("ws-abc123")

    @pytest.mark.asyncio
    async def test_rollback_snapshot_download_failure_escalates(
        self, rollback_mgr, sample_snapshot_key
    ):
        """Should escalate to PagerDuty if snapshot download fails."""
        mock_s3 = MagicMock()
        mock_s3.get_object.side_effect = Exception("S3 bucket not found")
        rollback_mgr._s3 = mock_s3

        result = await rollback_mgr.rollback_to_snapshot(
            snapshot_key=sample_snapshot_key,
            workspace_id="ws-abc123",
        )

        assert result["success"] is False
        assert result["pd_escalated"] is True
        assert "S3 bucket not found" in result["error"]
        rollback_mgr.pd.trigger_incident.assert_called_once()

    @pytest.mark.asyncio
    async def test_rollback_apply_failure_escalates(
        self, rollback_mgr, sample_snapshot_key, sample_tf_state
    ):
        """Should escalate to PagerDuty if the terraform apply fails."""
        mock_s3 = MagicMock()
        mock_s3.get_object.return_value = {
            "Body": MagicMock(read=MagicMock(return_value=json.dumps(sample_tf_state).encode("utf-8")))
        }
        rollback_mgr._s3 = mock_s3
        rollback_mgr._write_state_with_retry = AsyncMock()
        rollback_mgr.run_terraform_apply = AsyncMock(
            return_value={"success": False, "error": "Error: resource conflict"}
        )

        result = await rollback_mgr.rollback_to_snapshot(
            snapshot_key=sample_snapshot_key,
            workspace_id="ws-abc123",
        )

        assert result["success"] is False
        assert result["rollback_triggered"] is True
        assert result["pd_escalated"] is True
        assert "resource conflict" in result["error"]


# ═══════════════════════════════════════════════════════════════
#  Tests: State Lock Retry
# ═══════════════════════════════════════════════════════════════


class TestWriteStateWithRetry:
    """Tests for state lock retry logic."""

    @pytest.mark.asyncio
    async def test_retries_on_lock_conflict(self, rollback_mgr, sample_tf_state):
        """Should retry on 409 Conflict and succeed eventually."""
        # First call fails with 409, second succeeds
        rollback_mgr._write_terraform_state = AsyncMock(
            side_effect=[
                httpx.HTTPStatusError(
                    "409 Conflict",
                    request=MagicMock(),
                    response=MagicMock(status_code=409),
                ),
                None,  # Success
            ]
        )

        # Should not raise
        await rollback_mgr._write_state_with_retry("ws-abc123", sample_tf_state)

        assert rollback_mgr._write_terraform_state.call_count == 2

    @pytest.mark.asyncio
    async def test_raises_after_max_retries(self, rollback_mgr, sample_tf_state):
        """Should raise StateLockError after all retries are exhausted."""
        mock_conflict = httpx.HTTPStatusError(
            "409 Conflict",
            request=MagicMock(),
            response=MagicMock(status_code=409),
        )
        rollback_mgr._write_terraform_state = AsyncMock(side_effect=mock_conflict)

        with pytest.raises(StateLockError, match="State lock escalation"):
            await rollback_mgr._write_state_with_retry("ws-abc123", sample_tf_state)

        # Should have attempted all retries
        assert rollback_mgr._write_terraform_state.call_count == 5

    @pytest.mark.asyncio
    async def test_passes_through_non_lock_errors(self, rollback_mgr, sample_tf_state):
        """Should not retry on non-409 errors (e.g., 403 Forbidden)."""
        mock_forbidden = httpx.HTTPStatusError(
            "403 Forbidden",
            request=MagicMock(),
            response=MagicMock(status_code=403),
        )
        rollback_mgr._write_terraform_state = AsyncMock(side_effect=mock_forbidden)

        with pytest.raises(httpx.HTTPStatusError):
            await rollback_mgr._write_state_with_retry("ws-abc123", sample_tf_state)

        # Should only have tried once
        assert rollback_mgr._write_terraform_state.call_count == 1


# ═══════════════════════════════════════════════════════════════
#  Tests: TFC API
# ═══════════════════════════════════════════════════════════════


class TestTfcApi:
    """Tests for TFC API integration methods."""

    def test_auth_headers(self, rollback_mgr):
        """Should include Bearer token in headers."""
        headers = rollback_mgr._tfc_headers()
        assert headers["Authorization"] == "Bearer test-token-abc"
        assert headers["Content-Type"] == "application/vnd.api+json"

    def test_auth_headers_raises_without_token(self):
        """Should raise RuntimeError if token is empty."""
        mgr = TerraformRollbackManager(tfc_token="")
        with pytest.raises(RuntimeError, match="TFC_USER_TOKEN"):
            mgr._tfc_headers()

    @pytest.mark.asyncio
    async def test_read_terraform_state_success(self, rollback_mgr):
        """Should fetch state version and download the state JSON."""
        mock_state_json = {
            "version": 4,
            "serial": 42,
            "resources": [{"address": "aws_instance.test", "type": "aws_instance"}],
        }

        with patch("finops_swarm.clients.terraform_rollback.httpx.AsyncClient") as MockClient:
            mock_client = MagicMock()

            # First call: get current state version
            mock_state_ver_response = MagicMock()
            mock_state_ver_response.json.return_value = {
                "data": {
                    "attributes": {
                        "hosted-json-state-download-url": "https://tfc.example.com/state.json",
                    }
                }
            }
            mock_state_ver_response.raise_for_status = MagicMock()

            # Second call: download state
            mock_download_response = MagicMock()
            mock_download_response.json.return_value = mock_state_json
            mock_download_response.raise_for_status = MagicMock()

            # Set up the mock context manager
            mock_client.__aenter__.return_value = mock_client
            mock_client.get.side_effect = [
                mock_state_ver_response,
                mock_download_response,
            ]
            MockClient.return_value = mock_client

            result = await rollback_mgr._read_terraform_state("ws-abc123")
            assert result["serial"] == 42
            assert result["resources"][0]["address"] == "aws_instance.test"

    @pytest.mark.asyncio
    async def test_read_terraform_state_empty_when_no_state(self, rollback_mgr):
        """Should return empty state when no current state version exists."""
        with patch("finops_swarm.clients.terraform_rollback.httpx.AsyncClient") as MockClient:
            mock_client = MagicMock()
            mock_response = MagicMock()
            mock_response.json.return_value = {"data": {"attributes": {}}}
            mock_response.raise_for_status = MagicMock()

            mock_client.__aenter__.return_value = mock_client
            mock_client.get.return_value = mock_response
            MockClient.return_value = mock_client

            result = await rollback_mgr._read_terraform_state("ws-new")
            assert result["serial"] == 1
            assert result["resources"] == []

    @pytest.mark.asyncio
    async def test_run_terraform_apply_happy_path(self, rollback_mgr):
        """Should create run, confirm apply, poll, and return success."""
        with patch("finops_swarm.clients.terraform_rollback.httpx.AsyncClient") as MockClient:
            mock_client = MagicMock()
            mock_client.__aenter__.return_value = mock_client

            # POST /runs → returns run ID
            mock_create = MagicMock()
            mock_create.json.return_value = {"data": {"id": "run-abc123"}}
            mock_create.raise_for_status = MagicMock()

            # POST /runs/:id/actions/apply → success
            mock_confirm = MagicMock()
            mock_confirm.raise_for_status = MagicMock()

            # Polling: planned → applying → applied
            mock_planned = MagicMock()
            mock_planned.json.return_value = {
                "data": {"attributes": {"status": "planned"}}
            }
            mock_planned.raise_for_status = MagicMock()

            mock_applying = MagicMock()
            mock_applying.json.return_value = {
                "data": {"attributes": {"status": "applying"}}
            }
            mock_applying.raise_for_status = MagicMock()

            mock_applied = MagicMock()
            mock_applied.json.return_value = {
                "data": {"attributes": {"status": "applied"}}
            }
            mock_applied.raise_for_status = MagicMock()

            # POST /runs, POST /runs/:id/actions/apply, 3x GET /runs/:id
            mock_client.post.side_effect = [mock_create, mock_confirm]
            mock_client.get.side_effect = [mock_planned, mock_applying, mock_applied]

            result = await rollback_mgr.run_terraform_apply("ws-abc123")

            assert result["success"] is True
            assert result["run_id"] == "run-abc123"

    @pytest.mark.asyncio
    async def test_run_terraform_apply_errors(self, rollback_mgr):
        """Should detect errored runs and return failure."""
        with patch("finops_swarm.clients.terraform_rollback.httpx.AsyncClient") as MockClient:
            mock_client = MagicMock()
            mock_client.__aenter__.return_value = mock_client

            mock_create = MagicMock()
            mock_create.json.return_value = {"data": {"id": "run-xyz"}}
            mock_create.raise_for_status = MagicMock()
            mock_client.post.return_value = mock_create

            mock_errored = MagicMock()
            mock_errored.json.return_value = {
                "data": {"attributes": {"status": "errored"}}
            }
            mock_errored.raise_for_status = MagicMock()
            mock_client.get.return_value = mock_errored

            result = await rollback_mgr.run_terraform_apply("ws-abc123")

            assert result["success"] is False
            assert "errored" in result["error"]


# ═══════════════════════════════════════════════════════════════
#  Tests: PagerDuty Escalation
# ═══════════════════════════════════════════════════════════════


class TestPagerDutyEscalation:
    """Tests for PagerDuty escalation from rollback failures."""

    @pytest.mark.asyncio
    async def test_escalation_on_critical_failure(
        self, rollback_mgr, sample_snapshot_key
    ):
        """Should trigger PagerDuty incident on critical failure."""
        mock_s3 = MagicMock()
        mock_s3.get_object.side_effect = Exception("S3 catastrophic failure")
        rollback_mgr._s3 = mock_s3

        result = await rollback_mgr.rollback_to_snapshot(
            snapshot_key=sample_snapshot_key,
            workspace_id="ws-abc123",
        )

        assert result["pd_escalated"] is True
        rollback_mgr.pd.trigger_incident.assert_called_once()
        args, kwargs = rollback_mgr.pd.trigger_incident.call_args
        assert "catastrophic failure" in kwargs.get("summary", str(args))
        assert kwargs.get("severity") == "critical"

    @pytest.mark.asyncio
    async def test_pagerduty_not_called_on_success(
        self, rollback_mgr, sample_snapshot_key, sample_tf_state
    ):
        """Should NOT trigger PagerDuty on successful rollback."""
        mock_s3 = MagicMock()
        mock_s3.get_object.return_value = {
            "Body": MagicMock(read=MagicMock(return_value=json.dumps(sample_tf_state).encode("utf-8")))
        }
        rollback_mgr._s3 = mock_s3
        rollback_mgr._write_state_with_retry = AsyncMock()
        rollback_mgr.run_terraform_apply = AsyncMock(
            return_value={"success": True, "run_id": "run-ok"}
        )

        await rollback_mgr.rollback_to_snapshot(
            snapshot_key=sample_snapshot_key,
            workspace_id="ws-abc123",
        )

        rollback_mgr.pd.trigger_incident.assert_not_called()
