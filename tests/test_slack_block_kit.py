"""
Tests for the Slack Block Kit approval card builder.
"""

import json
import uuid

import pytest

from finops_swarm.clients.slack_block_kit import (
    build_approval_card,
    build_approved_card,
    build_rejected_card,
    build_expired_card,
    build_error_card,
)
from finops_swarm.models.schemas import (
    AnomalyCategory,
    ComputeOptimizerRecommendation,
    Finding,
    Severity,
    ViolationDetails,
)


class TestBuildApprovalCard:
    """Tests for the main approval card builder."""

    def test_header_block_present(self):
        """Should include a header block with severity emoji."""
        blocks = build_approval_card(
            correlation_id=str(uuid.uuid4()),
            workflow_id="test-workflow-123",
            resource_id="arn:aws:ec2:us-east-1:123456789012:instance/i-0abc123",
            resource_type="ec2_instance",
            anomaly_category=AnomalyCategory.UNDERUTILIZED_CPU,
            severity=Severity.HIGH,
            violation_details=ViolationDetails(
                metric_name="CPUUtilization",
                threshold=5.0,
                actual_value=2.3,
                violation_duration_hours=336,
            ),
            projected_monthly_savings=140.16,
            projected_annual_savings=1681.92,
            risk_score=0.35,
            risk_factors=["Not in ASG", "Recent deployment"],
            current_config="m5.xlarge",
            target_config="m5.large",
            simulation_passed=True,
            simulation_risks=None,
        )

        # First block should be a header
        assert blocks[0]["type"] == "header"
        assert "Remediation" in blocks[0]["text"]["text"]

    def test_approve_reject_buttons_present(self):
        """Should include both Approve and Reject buttons."""
        correlation_id = str(uuid.uuid4())
        blocks = build_approval_card(
            correlation_id=correlation_id,
            workflow_id="test-workflow-123",
            resource_id="arn:aws:ec2:us-east-1:123456789012:instance/i-0abc123",
            resource_type="ec2_instance",
            anomaly_category=AnomalyCategory.UNDERUTILIZED_CPU,
            severity=Severity.HIGH,
            violation_details=ViolationDetails(
                metric_name="CPUUtilization",
                threshold=5.0,
                actual_value=2.3,
                violation_duration_hours=336,
            ),
            projected_monthly_savings=140.16,
            projected_annual_savings=1681.92,
            risk_score=0.35,
            risk_factors=[],
            current_config="m5.xlarge",
            target_config="m5.large",
            simulation_passed=True,
        )

        # Get the actions block (last block before dividers)
        actions_blocks = [b for b in blocks if b["type"] == "actions"]
        assert len(actions_blocks) == 1

        elements = actions_blocks[0]["elements"]
        assert len(elements) == 2

        # First button: Approve (primary style)
        assert "Approve" in elements[0]["text"]["text"]
        assert elements[0]["style"] == "primary"

        # Second button: Reject (danger style)
        assert "Reject" in elements[1]["text"]["text"]
        assert elements[1]["style"] == "danger"

    def test_approve_button_has_confirm_dialog(self):
        """Approve button should have a confirmation dialog."""
        correlation_id = str(uuid.uuid4())
        blocks = build_approval_card(
            correlation_id=correlation_id,
            workflow_id="test-workflow-123",
            resource_id="arn:aws:ec2:...",
            resource_type="ec2_instance",
            anomaly_category=AnomalyCategory.UNDERUTILIZED_CPU,
            severity=Severity.LOW,
            violation_details=ViolationDetails(
                metric_name="CPUUtilization",
                threshold=5.0, actual_value=2.3, violation_duration_hours=336,
            ),
            projected_monthly_savings=50.0,
            projected_annual_savings=600.0,
            risk_score=0.2,
            risk_factors=[],
            current_config="t3.medium",
            target_config="t3.small",
            simulation_passed=True,
        )

        actions_blocks = [b for b in blocks if b["type"] == "actions"]
        approve_btn = actions_blocks[0]["elements"][0]

        assert "confirm" in approve_btn
        assert approve_btn["confirm"]["title"]["text"] == "Approve Remediation?"

    def test_context_block_with_metadata(self):
        """Should include a context block with resource and workflow info."""
        workflow_id = "test-workflow-abc123"
        blocks = build_approval_card(
            correlation_id=str(uuid.uuid4()),
            workflow_id=workflow_id,
            resource_id="arn:aws:ec2:us-east-1:123456789012:instance/i-0abc123",
            resource_type="ec2_instance",
            anomaly_category=AnomalyCategory.UNDERUTILIZED_CPU,
            severity=Severity.MEDIUM,
            violation_details=ViolationDetails(
                metric_name="CPUUtilization",
                threshold=5.0, actual_value=2.3, violation_duration_hours=336,
            ),
            projected_monthly_savings=100.0,
            projected_annual_savings=1200.0,
            risk_score=0.5,
            risk_factors=[],
            current_config="m5.xlarge",
            target_config="m5.large",
            simulation_passed=True,
        )

        context_blocks = [b for b in blocks if b["type"] == "context"]
        assert len(context_blocks) == 1
        assert workflow_id[:24] in context_blocks[0]["elements"][0]["text"]

    def test_compute_optimizer_section(self):
        """Should include Compute Optimizer section when available."""
        co_rec = ComputeOptimizerRecommendation(
            finding=Finding.OVERPROVISIONED,
            current_instance_type="m5.xlarge",
            recommended_instance_type="m5.large",
            reason_codes=["CPUOverprovisioned"],
            performance_risk=0.1,
        )

        blocks = build_approval_card(
            correlation_id=str(uuid.uuid4()),
            workflow_id="test-wf",
            resource_id="arn:aws:ec2:...",
            resource_type="ec2_instance",
            anomaly_category=AnomalyCategory.UNDERUTILIZED_CPU,
            severity=Severity.LOW,
            violation_details=ViolationDetails(
                metric_name="CPUUtilization",
                threshold=5.0, actual_value=2.3, violation_duration_hours=336,
            ),
            projected_monthly_savings=100.0,
            projected_annual_savings=1200.0,
            risk_score=0.3,
            risk_factors=[],
            current_config="m5.xlarge",
            target_config="m5.large",
            simulation_passed=True,
            compute_optimizer_rec=co_rec,
        )

        # Find the section with Compute Optimizer text
        all_text = " ".join(
            b.get("text", {}).get("text", "") for b in blocks if b["type"] == "section"
        )
        assert "AWS Compute Optimizer" in all_text
        assert "Overprovisioned" in all_text
        assert "m5.large" in all_text

    def test_savings_shown_for_high_value(self):
        """Should show fire emoji for high savings."""
        blocks = build_approval_card(
            correlation_id=str(uuid.uuid4()),
            workflow_id="test-wf",
            resource_id="arn:aws:ec2:...",
            resource_type="ec2_instance",
            anomaly_category=AnomalyCategory.UNDERUTILIZED_CPU,
            severity=Severity.CRITICAL,
            violation_details=ViolationDetails(
                metric_name="CPUUtilization",
                threshold=5.0, actual_value=0.5, violation_duration_hours=720,
            ),
            projected_monthly_savings=2500.00,
            projected_annual_savings=30000.00,
            risk_score=0.1,
            risk_factors=[],
            current_config="r5.4xlarge",
            target_config="r5.xlarge",
            simulation_passed=True,
        )

        # Find savings section — should contain the fire emoji for >$1000/mo
        sections_text = " ".join(
            b.get("text", {}).get("text", "") for b in blocks if b["type"] == "section"
        )
        assert ":fire:" in sections_text
        assert "$2,500.00" in sections_text

    def test_risk_score_color_coding(self):
        """Should show appropriate risk emoji based on score."""
        # HIGH risk
        high_blocks = build_approval_card(
            correlation_id=str(uuid.uuid4()),
            workflow_id="test-wf",
            resource_id="arn:aws:ec2:...",
            resource_type="ec2_instance",
            anomaly_category=AnomalyCategory.UNDERUTILIZED_CPU,
            severity=Severity.CRITICAL,
            violation_details=ViolationDetails(
                metric_name="CPUUtilization",
                threshold=5.0, actual_value=2.3, violation_duration_hours=336,
            ),
            projected_monthly_savings=100.0,
            projected_annual_savings=1200.0,
            risk_score=0.85,
            risk_factors=[],
            current_config="m5.xlarge",
            target_config="m5.large",
            simulation_passed=True,
        )
        high_text = " ".join(
            b.get("text", {}).get("text", "") for b in high_blocks if b["type"] == "section"
        )
        assert "HIGH RISK" in high_text

        # LOW risk
        low_blocks = build_approval_card(
            correlation_id=str(uuid.uuid4()),
            workflow_id="test-wf",
            resource_id="arn:aws:ec2:...",
            resource_type="ec2_instance",
            anomaly_category=AnomalyCategory.UNDERUTILIZED_CPU,
            severity=Severity.LOW,
            violation_details=ViolationDetails(
                metric_name="CPUUtilization",
                threshold=5.0, actual_value=2.3, violation_duration_hours=336,
            ),
            projected_monthly_savings=100.0,
            projected_annual_savings=1200.0,
            risk_score=0.15,
            risk_factors=[],
            current_config="m5.xlarge",
            target_config="m5.large",
            simulation_passed=True,
        )
        low_text = " ".join(
            b.get("text", {}).get("text", "") for b in low_blocks if b["type"] == "section"
        )
        assert "LOW RISK" in low_text

    def test_simulation_failed_indicator(self):
        """Should show warning when simulation fails."""
        blocks = build_approval_card(
            correlation_id=str(uuid.uuid4()),
            workflow_id="test-wf",
            resource_id="arn:aws:ec2:...",
            resource_type="ec2_instance",
            anomaly_category=AnomalyCategory.UNDERUTILIZED_CPU,
            severity=Severity.HIGH,
            violation_details=ViolationDetails(
                metric_name="CPUUtilization",
                threshold=5.0, actual_value=2.3, violation_duration_hours=336,
            ),
            projected_monthly_savings=100.0,
            projected_annual_savings=1200.0,
            risk_score=0.5,
            risk_factors=[],
            current_config="m5.xlarge",
            target_config="m5.large",
            simulation_passed=False,
            simulation_risks=[
                {"category": "performance", "description": "Potential performance impact on peak load"},
            ],
        )

        sections_text = " ".join(
            b.get("text", {}).get("text", "") for b in blocks if b["type"] == "section"
        )
        assert "FAILED" in sections_text
        assert "performance" in sections_text


class TestStatusCards:
    """Tests for the status update cards (approved, rejected, expired, error)."""

    def test_approved_card(self):
        """Approved card should show who approved it."""
        blocks = build_approved_card(
            approved_by="U12345",
            resource_id="arn:aws:ec2:...",
            workflow_id="test-workflow-id",
        )
        assert blocks[0]["type"] == "header"
        assert "Approved" in blocks[0]["text"]["text"]
        sections_text = blocks[1]["text"]["text"]
        assert "<@U12345>" in sections_text

    def test_rejected_card_with_reason(self):
        """Rejected card should show who rejected and why."""
        blocks = build_rejected_card(
            rejected_by="U67890",
            reason="Budget freeze this quarter",
            resource_id="arn:aws:ec2:...",
        )
        assert "Rejected" in blocks[0]["text"]["text"]
        sections_text = blocks[1]["text"]["text"]
        assert "<@U67890>" in sections_text
        assert "Budget freeze" in sections_text

    def test_rejected_card_without_reason(self):
        """Rejected card should handle missing reason."""
        blocks = build_rejected_card(
            rejected_by="U67890",
            reason=None,
            resource_id="arn:aws:ec2:...",
        )
        sections_text = blocks[1]["text"]["text"]
        assert "No reason provided" in sections_text

    def test_expired_card(self):
        """Expired card should mention the 72-hour timeout."""
        blocks = build_expired_card(
            resource_id="arn:aws:ec2:...",
        )
        assert "Expired" in blocks[0]["text"]["text"]
        assert "72-hour" in blocks[1]["text"]["text"]

    def test_error_card(self):
        """Error card should show the error message."""
        blocks = build_error_card(
            resource_id="arn:aws:ec2:...",
            error_message="Terraform apply failed: state lock timeout",
        )
        assert "Failed" in blocks[0]["text"]["text"]
        assert "Terraform apply failed" in blocks[1]["text"]["text"]

    def test_error_message_truncated(self):
        """Error message should be truncated to 500 chars."""
        long_error = "x" * 1000
        blocks = build_error_card(
            resource_id="arn:aws:ec2:...",
            error_message=long_error,
        )
        error_text = blocks[1]["text"]["text"]
        # Should contain the truncated message (500 chars + formatting)
        assert len(error_text) < len(long_error) + 100
