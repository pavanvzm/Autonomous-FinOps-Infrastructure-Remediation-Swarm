"""
Tests for the RemediationOrchestrator Temporal workflow.

Uses Temporal's built-in test framework to verify:
  - Full pipeline: telemetry → finops → IaC → simulation → approval → apply → verify
  - Retry loop on IaC/simulation failure (up to 3 attempts)
  - HITL approval signals (approve/reject/expire)
  - Rollback on verification failure
  - Query handlers
  - _derive_terraform_address helper
"""

import asyncio
from datetime import timedelta

import pytest
from temporalio import activity, workflow
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from finops_swarm.workflows.remediation_workflow import RemediationOrchestrator


# ═══════════════════════════════════════════════════════════════
#  Fixtures
# ═══════════════════════════════════════════════════════════════


@pytest.fixture
def anomaly_event() -> dict:
    """Standard anomaly event fixture used across tests."""
    return {
        "eventId": "evt-123e4567-e89b-12d3-a456-426614174000",
        "eventType": "AnomalyDetected",
        "timestamp": "2026-06-01T10:30:00Z",
        "producer": "telemetry-agent-v1",
        "accountId": "123456789012",
        "region": "us-east-1",
        "resourceId": "i-0abc123def456",
        "resourceType": "ec2_instance",
        "anomalyCategory": "underutilized_cpu",
        "severity": "high",
        "violationDetails": {
            "metric_name": "CPUUtilization",
            "threshold": 20.0,
            "actual_value": 5.2,
            "violation_duration_hours": 72,
        },
        "telemetry": {
            "tags": {"environment": "production"},
            "current_instance_type": "m5.xlarge",
            "auto_scaling_group_name": None,
        },
    }


# ═══════════════════════════════════════════════════════════════
#  Helper: Create @activity.defn mocked activities
# ═══════════════════════════════════════════════════════════════


def mock_activity(name: str, impl):
    """Create a properly @activity.defn decorated mock activity function."""
    @activity.defn(name=name)
    async def fn(*args, **kwargs):
        return await impl(*args, **kwargs)
    return fn


# ═══════════════════════════════════════════════════════════════
#  Tests: _derive_terraform_address (static method, no Temporal)
# ═══════════════════════════════════════════════════════════════


class TestDeriveTerraformAddress:
    """Tests for the static _derive_terraform_address helper."""

    def test_ec2_instance(self):
        addr = RemediationOrchestrator._derive_terraform_address(
            "i-0abc123def456", "ec2_instance"
        )
        assert addr == "aws_instance.i-0abc123def456"

    def test_ebs_volume(self):
        addr = RemediationOrchestrator._derive_terraform_address(
            "vol-0abc123def456", "ebs_volume"
        )
        assert addr == "aws_ebs_volume.vol-0abc123def456"

    def test_rds_instance(self):
        addr = RemediationOrchestrator._derive_terraform_address(
            "db-ABC123", "rds_instance"
        )
        assert addr == "aws_db_instance.db-ABC123"

    def test_arn_resource(self):
        addr = RemediationOrchestrator._derive_terraform_address(
            "arn:aws:ec2:us-east-1:123456789012:instance/i-0abc", "ec2_instance"
        )
        assert addr == "aws_instance.i-0abc"

    def test_unknown_type(self):
        addr = RemediationOrchestrator._derive_terraform_address(
            "custom-123", "lambda_function"
        )
        assert addr == "aws_lambda_function.custom-123"


# ═══════════════════════════════════════════════════════════════
#  Tests: Signals and Queries (via WorkflowEnvironment)
# ═══════════════════════════════════════════════════════════════


@workflow.defn
class SignalTestWorkflow:
    """Minimal workflow to test signal handlers."""

    def __init__(self):
        self._result = None

    @workflow.signal
    async def approve(self, approved_by: str) -> None:
        self._result = {"action": "approved", "by": approved_by}

    @workflow.signal
    async def reject(self, approved_by: str, reason: str = "") -> None:
        self._result = {"action": "rejected", "by": approved_by, "reason": reason}

    @workflow.query
    def get_result(self) -> dict:
        return self._result or {"action": "pending"}

    @workflow.run
    async def run(self) -> dict:
        await workflow.wait_condition(lambda: self._result is not None, timeout=timedelta(hours=1))
        return self._result


class TestSignalsAndQueries:
    """Tests for signal and query handlers via WorkflowEnvironment."""

    @pytest.mark.asyncio
    async def test_approve_signal(self):
        """Should set approval_status to 'approved' on signal."""
        async with await WorkflowEnvironment.start_time_skipping() as env:
            worker = Worker(
                env.client,
                task_queue="test-queue",
                workflows=[SignalTestWorkflow],
                activities=[],
            )
            async with worker:
                handle = await env.client.start_workflow(
                    SignalTestWorkflow.run,
                    id="test-approve-signal",
                    task_queue="test-queue",
                )
                await env.sleep(0.1)
                await handle.signal(SignalTestWorkflow.approve, "alice@acme.com")
                result = await handle.result()
                assert result["action"] == "approved"
                assert result["by"] == "alice@acme.com"

    @pytest.mark.asyncio
    async def test_reject_signal(self):
        """Should set approval_status to 'rejected' on reject signal."""
        async with await WorkflowEnvironment.start_time_skipping() as env:
            worker = Worker(
                env.client,
                task_queue="test-queue",
                workflows=[SignalTestWorkflow],
                activities=[],
            )
            async with worker:
                handle = await env.client.start_workflow(
                    SignalTestWorkflow.run,
                    id="test-reject-signal",
                    task_queue="test-queue",
                )
                await env.sleep(0.1)
                await handle.signal(SignalTestWorkflow.reject, "bob@acme.com", "Too risky")
                result = await handle.result()
                assert result["action"] == "rejected"
                assert result["by"] == "bob@acme.com"
                assert result["reason"] == "Too risky"

    @pytest.mark.asyncio
    async def test_reject_without_reason(self):
        """Should use empty string as default reason."""
        async with await WorkflowEnvironment.start_time_skipping() as env:
            worker = Worker(
                env.client,
                task_queue="test-queue",
                workflows=[SignalTestWorkflow],
                activities=[],
            )
            async with worker:
                handle = await env.client.start_workflow(
                    SignalTestWorkflow.run,
                    id="test-reject-no-reason",
                    task_queue="test-queue",
                )
                await env.sleep(0.1)
                await handle.signal(SignalTestWorkflow.reject, "bob@acme.com")
                result = await handle.result()
                assert result["action"] == "rejected"
                assert result["reason"] == ""

    @pytest.mark.asyncio
    async def test_phase_query(self, anomaly_event):
        """Should return current phase via query."""
        async with await WorkflowEnvironment.start_time_skipping() as env:
            async def telemetry_fn(*args, **kwargs):
                return {"current_instance_type": "m5.xlarge", "tags": {}}
            async def finops_fn(*args, **kwargs):
                return {"monthly_savings": 100.0, "risk_score": 0.3, "risk_factors": []}
            async def iac_fn(*args, **kwargs):
                return {"success": True, "proposal": {}}
            async def sim_fn(*args, **kwargs):
                return {"can_proceed": True, "simulation": {"status": "passed"}}
            async def slack_fn(*args, **kwargs):
                return {"channel": "C123", "ts": "1234567890.123"}

            worker = Worker(
                env.client,
                task_queue="test-queue",
                workflows=[RemediationOrchestrator],
                activities=[
                    mock_activity("analyze_telemetry_activity", telemetry_fn),
                    mock_activity("finops_strategy_activity", finops_fn),
                    mock_activity("generate_iac_activity", iac_fn),
                    mock_activity("simulate_remediation_activity", sim_fn),
                    mock_activity("request_slack_approval_activity", slack_fn),
                    mock_activity("notify_approval_result_activity", slack_fn),
                    mock_activity("execute_remediation_activity", slack_fn),
                    mock_activity("verify_remediation_activity", slack_fn),
                    mock_activity("rollback_activity", slack_fn),
                    mock_activity("publish_result_activity", slack_fn),
                ],
            )
            async with worker:
                handle = await env.client.start_workflow(
                    RemediationOrchestrator.run,
                    anomaly_event,
                    id="test-phase-query",
                    task_queue="test-queue",
                )
                await env.sleep(0.3)

                # Should be in approval phase now
                phase = await handle.query(RemediationOrchestrator.current_phase)
                assert phase == "hitl_approval"


# ═══════════════════════════════════════════════════════════════
#  Tests: Full Pipeline
# ═══════════════════════════════════════════════════════════════


class TestSuccessfulPipeline:
    """Tests for the full successful pipeline flow."""

    @pytest.mark.asyncio
    async def test_full_success_pipeline(self, anomaly_event):
        """Should complete the full pipeline successfully when all activities pass."""
        async with await WorkflowEnvironment.start_time_skipping() as env:
            async def telemetry_fn(*args, **kwargs):
                return {
                    "current_instance_type": "m5.xlarge",
                    "tags": {"environment": "production"},
                }
            async def finops_fn(*args, **kwargs):
                return {
                    "monthly_savings": 150.0, "risk_score": 0.4,
                    "risk_factors": ["Production environment"],
                    "current_config": "m5.xlarge", "target_config": "m5.large",
                    "recommendation": "resize:m5.xlarge->m5.large",
                }
            async def iac_fn(*args, **kwargs):
                return {
                    "success": True,
                    "proposal": {
                        "proposal_id": "prop-123", "resource_id": "i-0abc123def456",
                        "resource_type": "ec2_instance",
                        "terraform_resource_address": "aws_instance.i-0abc123def456",
                        "change_type": "resize",
                        "changes": [{"field": "instance_type", "old_value": "m5.xlarge", "new_value": "m5.large", "change_category": "modification"}],
                        "estimated_monthly_savings": 150.0,
                    },
                }
            async def sim_fn(*args, **kwargs):
                return {"can_proceed": True, "simulation": {"proposal_id": "prop-123", "status": "passed", "risk_flags": [], "state_validation": {"is_valid": True, "issues": []}}}
            async def slack_fn(*args, **kwargs):
                return {"channel": "C123", "ts": "1234567890.123"}
            async def notify_fn(*args, **kwargs):
                return {"sent": True}
            async def exec_fn(*args, **kwargs):
                return {"success": True, "apply_output": "Run completed: run-abc123", "snapshot_key": "snapshots/ws-test/test.json", "error_details": None}
            async def verify_fn(*args, **kwargs):
                return {"healthy": True, "details": "All checks passed"}
            async def publish_fn(*args, **kwargs):
                return {"published": True}

            worker = Worker(
                env.client,
                task_queue="test-queue",
                workflows=[RemediationOrchestrator],
                activities=[
                    mock_activity("analyze_telemetry_activity", telemetry_fn),
                    mock_activity("finops_strategy_activity", finops_fn),
                    mock_activity("generate_iac_activity", iac_fn),
                    mock_activity("simulate_remediation_activity", sim_fn),
                    mock_activity("request_slack_approval_activity", slack_fn),
                    mock_activity("notify_approval_result_activity", notify_fn),
                    mock_activity("execute_remediation_activity", exec_fn),
                    mock_activity("verify_remediation_activity", verify_fn),
                    mock_activity("rollback_activity", exec_fn),
                    mock_activity("publish_result_activity", publish_fn),
                ],
            )
            async with worker:
                handle = await env.client.start_workflow(
                    RemediationOrchestrator.run,
                    anomaly_event,
                    id="test-success-pipeline",
                    task_queue="test-queue",
                )
                await env.sleep(0.3)

                phase = await handle.query(RemediationOrchestrator.current_phase)
                assert phase == "hitl_approval", f"Expected hitl_approval, got {phase}"

                await handle.signal(RemediationOrchestrator.approve, "alice@acme.com")
                result = await handle.result()
                assert result["outcome"] == "completed"
                assert result["error"] is None

    @pytest.mark.asyncio
    async def test_rejected_pipeline(self, anomaly_event):
        """Should stop at approval phase when rejected."""
        async with await WorkflowEnvironment.start_time_skipping() as env:
            async def telemetry_fn(*args, **kwargs):
                return {"current_instance_type": "m5.xlarge", "tags": {}}
            async def finops_fn(*args, **kwargs):
                return {"monthly_savings": 100.0, "risk_score": 0.3, "risk_factors": []}
            async def iac_fn(*args, **kwargs):
                return {"success": True, "proposal": {"proposal_id": "prop-123", "resource_id": "i-0abc123def456", "resource_type": "ec2_instance", "terraform_resource_address": "aws_instance.i-0abc123def456", "change_type": "resize", "changes": []}}
            async def sim_fn(*args, **kwargs):
                return {"can_proceed": True, "simulation": {"status": "passed"}}
            async def slack_fn(*args, **kwargs):
                return {"channel": "C123", "ts": "1234567890.123"}
            async def notify_fn(*args, **kwargs):
                return {"sent": True}

            worker = Worker(
                env.client,
                task_queue="test-queue",
                workflows=[RemediationOrchestrator],
                activities=[
                    mock_activity("analyze_telemetry_activity", telemetry_fn),
                    mock_activity("finops_strategy_activity", finops_fn),
                    mock_activity("generate_iac_activity", iac_fn),
                    mock_activity("simulate_remediation_activity", sim_fn),
                    mock_activity("request_slack_approval_activity", slack_fn),
                    mock_activity("notify_approval_result_activity", notify_fn),
                    mock_activity("execute_remediation_activity", slack_fn),
                    mock_activity("verify_remediation_activity", slack_fn),
                    mock_activity("rollback_activity", slack_fn),
                    mock_activity("publish_result_activity", notify_fn),
                ],
            )
            async with worker:
                handle = await env.client.start_workflow(
                    RemediationOrchestrator.run,
                    anomaly_event,
                    id="test-rejected-pipeline",
                    task_queue="test-queue",
                )
                await env.sleep(0.3)

                await handle.signal(RemediationOrchestrator.reject, "bob@acme.com", "Too many unknowns")
                result = await handle.result()
                assert result["outcome"] == "rejected"
                assert "Too many unknowns" in result["error"]


class TestSimulationRetryLoop:
    """Tests for the IaC + simulation retry loop (up to 3 attempts)."""

    @pytest.mark.asyncio
    async def test_retry_on_iac_failure_then_succeed(self, anomaly_event):
        """Should retry IaC generation if it fails, then succeed on retry."""
        async with await WorkflowEnvironment.start_time_skipping() as env:
            attempt_count = {"value": 0}

            async def telemetry_fn(*args, **kwargs):
                return {"current_instance_type": "m5.xlarge", "tags": {}}
            async def finops_fn(*args, **kwargs):
                return {"monthly_savings": 100.0, "risk_score": 0.3, "risk_factors": []}

            async def iac_impl(*args, **kwargs):
                attempt_count["value"] += 1
                if attempt_count["value"] <= 1:
                    return {"success": False, "error": "Terraform state parse error"}
                return {"success": True, "proposal": {"proposal_id": f"prop-{attempt_count['value']}", "resource_id": "i-0abc123def456", "resource_type": "ec2_instance", "terraform_resource_address": "aws_instance.i-0abc123def456", "change_type": "resize", "changes": []}}

            async def sim_fn(*args, **kwargs):
                return {"can_proceed": True, "simulation": {"status": "passed"}}
            async def slack_fn(*args, **kwargs):
                return {"channel": "C123", "ts": "1234567890.123"}
            async def notify_fn(*args, **kwargs):
                return {"sent": True}
            async def exec_fn(*args, **kwargs):
                return {"success": True, "apply_output": "ok", "snapshot_key": "snap/test.json"}
            async def verify_fn(*args, **kwargs):
                return {"healthy": True, "details": "ok"}
            async def publish_fn(*args, **kwargs):
                return {"published": True}

            worker = Worker(
                env.client,
                task_queue="test-queue",
                workflows=[RemediationOrchestrator],
                activities=[
                    mock_activity("analyze_telemetry_activity", telemetry_fn),
                    mock_activity("finops_strategy_activity", finops_fn),
                    mock_activity("generate_iac_activity", iac_impl),
                    mock_activity("simulate_remediation_activity", sim_fn),
                    mock_activity("request_slack_approval_activity", slack_fn),
                    mock_activity("notify_approval_result_activity", notify_fn),
                    mock_activity("execute_remediation_activity", exec_fn),
                    mock_activity("verify_remediation_activity", verify_fn),
                    mock_activity("rollback_activity", exec_fn),
                    mock_activity("publish_result_activity", publish_fn),
                ],
            )
            async with worker:
                handle = await env.client.start_workflow(
                    RemediationOrchestrator.run,
                    anomaly_event,
                    id="test-iac-retry",
                    task_queue="test-queue",
                )
                await env.sleep(0.3)
                await handle.signal(RemediationOrchestrator.approve, "alice@acme.com")
                result = await handle.result()
                assert result["outcome"] == "completed"
                assert attempt_count["value"] == 2

    @pytest.mark.asyncio
    async def test_fails_after_max_retries(self, anomaly_event):
        """Should fail after 3 IaC generation retries."""
        async with await WorkflowEnvironment.start_time_skipping() as env:
            async def telemetry_fn(*args, **kwargs):
                return {"current_instance_type": "m5.xlarge", "tags": {}}
            async def finops_fn(*args, **kwargs):
                return {"monthly_savings": 100.0, "risk_score": 0.3, "risk_factors": []}
            async def always_fail_iac(*args, **kwargs):
                return {"success": False, "error": "Persistent parse error"}
            async def publish_fn(*args, **kwargs):
                return {"published": True}

            worker = Worker(
                env.client,
                task_queue="test-queue",
                workflows=[RemediationOrchestrator],
                activities=[
                    mock_activity("analyze_telemetry_activity", telemetry_fn),
                    mock_activity("finops_strategy_activity", finops_fn),
                    mock_activity("generate_iac_activity", always_fail_iac),
                    mock_activity("simulate_remediation_activity", telemetry_fn),
                    mock_activity("request_slack_approval_activity", telemetry_fn),
                    mock_activity("notify_approval_result_activity", telemetry_fn),
                    mock_activity("execute_remediation_activity", telemetry_fn),
                    mock_activity("verify_remediation_activity", telemetry_fn),
                    mock_activity("rollback_activity", telemetry_fn),
                    mock_activity("publish_result_activity", publish_fn),
                ],
            )
            async with worker:
                handle = await env.client.start_workflow(
                    RemediationOrchestrator.run,
                    anomaly_event,
                    id="test-max-retries",
                    task_queue="test-queue",
                )
                result = await handle.result()
                assert result["outcome"] == "failed"
                assert "IaC generation failed after all retries" in result["error"]


class TestRollbackOnFailure:
    """Tests for rollback when execution or verification fails."""

    @pytest.mark.asyncio
    async def test_rollback_on_apply_failure(self, anomaly_event):
        """Should rollback when terraform apply fails."""
        async with await WorkflowEnvironment.start_time_skipping() as env:
            async def telemetry_fn(*args, **kwargs):
                return {"current_instance_type": "m5.xlarge", "tags": {}}
            async def finops_fn(*args, **kwargs):
                return {"monthly_savings": 100.0, "risk_score": 0.3, "risk_factors": []}
            async def iac_fn(*args, **kwargs):
                return {"success": True, "proposal": {}}
            async def sim_fn(*args, **kwargs):
                return {"can_proceed": True, "simulation": {"status": "passed"}}
            async def slack_fn(*args, **kwargs):
                return {"channel": "C123", "ts": "1234567890.123"}
            async def notify_fn(*args, **kwargs):
                return {"sent": True}

            rollback_called = {"value": False}

            async def exec_fn(*args, **kwargs):
                return {"success": False, "error_details": "Apply failed", "snapshot_key": "snap/test.json"}
            async def rollback_fn(*args, **kwargs):
                rollback_called["value"] = True
                return {"success": True}
            async def publish_fn(*args, **kwargs):
                return {"published": True}

            worker = Worker(
                env.client,
                task_queue="test-queue",
                workflows=[RemediationOrchestrator],
                activities=[
                    mock_activity("analyze_telemetry_activity", telemetry_fn),
                    mock_activity("finops_strategy_activity", finops_fn),
                    mock_activity("generate_iac_activity", iac_fn),
                    mock_activity("simulate_remediation_activity", sim_fn),
                    mock_activity("request_slack_approval_activity", slack_fn),
                    mock_activity("notify_approval_result_activity", notify_fn),
                    mock_activity("execute_remediation_activity", exec_fn),
                    mock_activity("verify_remediation_activity", slack_fn),
                    mock_activity("rollback_activity", rollback_fn),
                    mock_activity("publish_result_activity", publish_fn),
                ],
            )
            async with worker:
                handle = await env.client.start_workflow(
                    RemediationOrchestrator.run,
                    anomaly_event,
                    id="test-rollback-apply",
                    task_queue="test-queue",
                )
                await env.sleep(0.3)
                await handle.signal(RemediationOrchestrator.approve, "alice@acme.com")
                result = await handle.result()
                assert result["outcome"] == "rolled_back"
                assert "Apply failed" in result["error"]
                assert rollback_called["value"] is True

    @pytest.mark.asyncio
    async def test_rollback_on_verification_failure(self, anomaly_event):
        """Should rollback when post-apply verification fails."""
        async with await WorkflowEnvironment.start_time_skipping() as env:
            async def telemetry_fn(*args, **kwargs):
                return {"current_instance_type": "m5.xlarge", "tags": {}}
            async def finops_fn(*args, **kwargs):
                return {"monthly_savings": 100.0, "risk_score": 0.3, "risk_factors": []}
            async def iac_fn(*args, **kwargs):
                return {"success": True, "proposal": {}}
            async def sim_fn(*args, **kwargs):
                return {"can_proceed": True, "simulation": {"status": "passed"}}
            async def slack_fn(*args, **kwargs):
                return {"channel": "C123", "ts": "1234567890.123"}
            async def notify_fn(*args, **kwargs):
                return {"sent": True}

            rollback_called = {"value": False}

            async def exec_fn(*args, **kwargs):
                return {"success": True, "apply_output": "ok", "snapshot_key": "snap/test.json"}
            async def verify_fail_fn(*args, **kwargs):
                return {"healthy": False, "details": "Resource not responding"}
            async def rollback_fn(*args, **kwargs):
                rollback_called["value"] = True
                return {"success": True}
            async def publish_fn(*args, **kwargs):
                return {"published": True}

            worker = Worker(
                env.client,
                task_queue="test-queue",
                workflows=[RemediationOrchestrator],
                activities=[
                    mock_activity("analyze_telemetry_activity", telemetry_fn),
                    mock_activity("finops_strategy_activity", finops_fn),
                    mock_activity("generate_iac_activity", iac_fn),
                    mock_activity("simulate_remediation_activity", sim_fn),
                    mock_activity("request_slack_approval_activity", slack_fn),
                    mock_activity("notify_approval_result_activity", notify_fn),
                    mock_activity("execute_remediation_activity", exec_fn),
                    mock_activity("verify_remediation_activity", verify_fail_fn),
                    mock_activity("rollback_activity", rollback_fn),
                    mock_activity("publish_result_activity", publish_fn),
                ],
            )
            async with worker:
                handle = await env.client.start_workflow(
                    RemediationOrchestrator.run,
                    anomaly_event,
                    id="test-rollback-verify",
                    task_queue="test-queue",
                )
                await env.sleep(0.3)
                await handle.signal(RemediationOrchestrator.approve, "alice@acme.com")
                result = await handle.result()
                assert result["outcome"] == "rolled_back"
                assert "verification failed" in result["error"].lower()
                assert rollback_called["value"] is True
