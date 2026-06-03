"""
Tests for the Temporal remediation execution and rollback activities.
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from finops_swarm.activities.remediation import (
    execute_remediation_activity,
    rollback_activity,
    verify_remediation_activity,
    publish_result_activity,
)


class TestExecuteRemediationActivity:
    """Tests for execute_remediation_activity."""

    @pytest.mark.asyncio
    async def test_executes_successfully(self):
        """Should capture snapshot, run apply, return success."""
        data = {
            "proposals": [
                {
                    "terraform_resource_address": "aws_instance.web[0]",
                    "change_type": "resize",
                    "from": "m5.xlarge",
                    "to": "m5.large",
                }
            ],
            "correlation_id": "corr-test-123",
            "resource_id": "arn:aws:ec2:us-east-1:123456789012:instance/i-test",
            "workspace_id": "ws-test-123",
        }

        with patch(
            "finops_swarm.activities.remediation.TerraformRollbackManager"
        ) as MockMgr:
            mock_instance = MagicMock()
            mock_instance.capture_snapshot = AsyncMock(
                return_value="snapshots/ws-test/corr-test.json"
            )
            mock_instance.run_terraform_apply = AsyncMock(
                return_value={"success": True, "run_id": "run-test-123"}
            )
            MockMgr.return_value = mock_instance

            result = await execute_remediation_activity(data)

            assert result["success"] is True
            assert result["snapshot_key"] == "snapshots/ws-test/corr-test.json"
            assert result["error_details"] is None

            # Verify snapshot was captured
            mock_instance.capture_snapshot.assert_called_once()
            # Verify apply was run
            mock_instance.run_terraform_apply.assert_called_once_with("ws-test-123")

    @pytest.mark.asyncio
    async def test_returns_failure_on_apply_error(self):
        """Should return failure result when terraform apply fails."""
        data = {
            "proposals": [],
            "correlation_id": "corr-test-123",
            "resource_id": "arn:aws:ec2:...",
            "workspace_id": "ws-test-123",
        }

        with patch(
            "finops_swarm.activities.remediation.TerraformRollbackManager"
        ) as MockMgr:
            mock_instance = MagicMock()
            mock_instance.capture_snapshot = AsyncMock(return_value="snap/test.json")
            mock_instance.run_terraform_apply = AsyncMock(
                return_value={"success": False, "error": "Resource conflict"}
            )
            MockMgr.return_value = mock_instance

            result = await execute_remediation_activity(data)

            assert result["success"] is False
            assert "Resource conflict" in result["error_details"]

    @pytest.mark.asyncio
    async def test_returns_failure_on_snapshot_error(self):
        """Should return failure if snapshot capture fails."""
        data = {
            "proposals": [],
            "correlation_id": "corr-test-123",
            "resource_id": "arn:aws:ec2:...",
            "workspace_id": "ws-test-123",
        }

        with patch(
            "finops_swarm.activities.remediation.TerraformRollbackManager"
        ) as MockMgr:
            mock_instance = MagicMock()
            mock_instance.capture_snapshot = AsyncMock(
                side_effect=Exception("S3 unavailable")
            )
            MockMgr.return_value = mock_instance

            result = await execute_remediation_activity(data)

            assert result["success"] is False
            assert "S3 unavailable" in result["error_details"]


class TestRollbackActivity:
    """Tests for rollback_activity."""

    @pytest.mark.asyncio
    async def test_rollbacks_successfully(self):
        """Should call rollback_to_snapshot and return result."""
        data = {
            "snapshot_key": "snapshots/ws-test/corr-test.json",
            "workspace_id": "ws-test-123",
            "correlation_id": "corr-test-123",
        }

        with patch(
            "finops_swarm.activities.remediation.TerraformRollbackManager"
        ) as MockMgr:
            mock_instance = MagicMock()
            mock_instance.rollback_to_snapshot = AsyncMock(
                return_value={
                    "success": True,
                    "rollback_triggered": True,
                    "pd_escalated": False,
                    "error": None,
                }
            )
            MockMgr.return_value = mock_instance

            result = await rollback_activity(data)

            assert result["success"] is True
            mock_instance.rollback_to_snapshot.assert_called_once_with(
                snapshot_key="snapshots/ws-test/corr-test.json",
                workspace_id="ws-test-123",
            )

    @pytest.mark.asyncio
    async def test_handles_missing_snapshot(self):
        """Should return failure with PD escalation when no snapshot key."""
        data = {
            "snapshot_key": None,
            "workspace_id": "ws-test-123",
            "correlation_id": "corr-test-123",
        }

        result = await rollback_activity(data)

        assert result["success"] is False
        assert "No snapshot available" in result["error"]
        assert result["pd_escalated"] is True


class TestVerifyRemediationActivity:
    """Tests for verify_remediation_activity."""

    @pytest.mark.asyncio
    async def test_returns_healthy(self):
        """Should return healthy=True (placeholder)."""
        data = {
            "resource_id": "arn:aws:ec2:us-east-1:123456789012:instance/i-test",
            "resource_type": "ec2_instance",
        }

        result = await verify_remediation_activity(data)
        assert result["healthy"] is True


class TestPublishResultActivity:
    """Tests for publish_result_activity."""

    @pytest.mark.asyncio
    async def test_publishes_result(self):
        """Should return published=True."""
        data = {
            "correlation_id": "corr-test-123",
            "resource_id": "arn:aws:ec2:...",
            "outcome": "completed",
            "shared_state": {},
        }

        result = await publish_result_activity(data)
        assert result["published"] is True
        assert result["outcome"] == "completed"
