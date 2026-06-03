"""
Tests for the Slack approval Temporal activities.
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from finops_swarm.activities.approval import (
    request_slack_approval_activity,
    notify_approval_result_activity,
)
from finops_swarm.models.schemas import (
    AnomalyCategory,
    Severity,
)


class TestRequestSlackApprovalActivity:
    """Tests for the request_slack_approval_activity."""

    @pytest.mark.asyncio
    async def test_sends_approval_card(self):
        """Should send a Slack approval card with the correct data."""
        approval_data = {
            "correlation_id": "test-corr-id",
            "workflow_id": "test-workflow-id",
            "resource_id": "arn:aws:ec2:us-east-1:123456789012:instance/i-test",
            "resource_type": "ec2_instance",
            "anomaly_category": "underutilized_cpu",
            "severity": "high",
            "violation_details": {
                "metric_name": "CPUUtilization",
                "threshold": 5.0,
                "actual_value": 2.3,
                "violation_duration_hours": 336,
            },
            "projected_monthly_savings": 140.16,
            "projected_annual_savings": 1681.92,
            "risk_score": 0.35,
            "risk_factors": ["Not in ASG"],
            "current_config": "m5.xlarge",
            "target_config": "m5.large",
            "simulation_passed": True,
            "simulation_risks": None,
            "detected_at": "2026-01-01T00:00:00Z",
        }

        with patch("finops_swarm.activities.approval.SlackClient") as MockSlack:
            mock_instance = MagicMock()
            mock_instance.send_approval_card = AsyncMock(
                return_value={"ts": "12345.67890", "channel": "C12345"}
            )
            MockSlack.return_value = mock_instance

            result = await request_slack_approval_activity(approval_data)

            assert result["ts"] == "12345.67890"
            assert result["channel"] == "C12345"

            # Verify blocks were built and sent
            call_args = mock_instance.send_approval_card.call_args[1]
            assert "blocks" in call_args
            assert len(call_args["blocks"]) > 0
            # Should include Approve/Reject buttons
            actions_blocks = [b for b in call_args["blocks"] if b["type"] == "actions"]
            assert len(actions_blocks) == 1

    @pytest.mark.asyncio
    async def test_handles_compute_optimizer_data(self):
        """Should pass Compute Optimizer data to the Block Kit builder."""
        approval_data = {
            "correlation_id": "test-corr-id",
            "workflow_id": "test-wf",
            "resource_id": "arn:aws:ec2:...",
            "resource_type": "ec2_instance",
            "anomaly_category": "underutilized_cpu",
            "severity": "medium",
            "violation_details": {
                "metric_name": "CPUUtilization",
                "threshold": 5.0,
                "actual_value": 2.3,
                "violation_duration_hours": 336,
            },
            "projected_monthly_savings": 100.0,
            "projected_annual_savings": 1200.0,
            "risk_score": 0.3,
            "risk_factors": [],
            "current_config": "m5.xlarge",
            "target_config": "m5.large",
            "simulation_passed": True,
            "compute_optimizer_rec": {
                "finding": "Overprovisioned",
                "current_instance_type": "m5.xlarge",
                "recommended_instance_type": "m5.large",
                "reason_codes": ["CPUOverprovisioned"],
                "performance_risk": 0.1,
            },
        }

        with patch("finops_swarm.activities.approval.SlackClient") as MockSlack:
            mock_instance = MagicMock()
            mock_instance.send_approval_card = AsyncMock(
                return_value={"ts": "12345.67890", "channel": "C12345"}
            )
            MockSlack.return_value = mock_instance

            result = await request_slack_approval_activity(approval_data)

            assert result["ts"] == "12345.67890"
            # Blocks should contain CO data
            call_args = mock_instance.send_approval_card.call_args[1]
            blocks_text = str(call_args["blocks"])
            assert "Overprovisioned" in blocks_text


class TestNotifyApprovalResultActivity:
    """Tests for the notify_approval_result_activity."""

    @pytest.mark.asyncio
    async def test_expired_status_updates_card(self):
        """Should update the card when approval expires."""
        notification_data = {
            "channel": "C12345",
            "message_ts": "12345.67890",
            "resource_id": "arn:aws:ec2:us-east-1:123456789012:instance/i-test",
            "status": "expired",
        }

        with patch("finops_swarm.activities.approval.SlackClient") as MockSlack:
            mock_instance = MagicMock()
            mock_instance.update_approval_card = AsyncMock(
                return_value={"ts": "67890.12345", "channel": "C12345"}
            )
            MockSlack.return_value = mock_instance

            result = await notify_approval_result_activity(notification_data)

            assert result["status"] == "expired"
            mock_instance.update_approval_card.assert_called_once()

    @pytest.mark.asyncio
    async def test_rejected_status_does_not_update_card(self):
        """Should not update the card for rejected status (already done by webhook)."""
        notification_data = {
            "channel": "C12345",
            "message_ts": "12345.67890",
            "resource_id": "arn:aws:ec2:...",
            "status": "rejected",
        }

        with patch("finops_swarm.activities.approval.SlackClient") as MockSlack:
            mock_instance = MagicMock()
            MockSlack.return_value = mock_instance

            result = await notify_approval_result_activity(notification_data)

            assert result["status"] == "rejected"
            # Should NOT call update_approval_card for rejected status
            mock_instance.update_approval_card.assert_not_called()
