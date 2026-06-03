"""
RemediationOrchestrator — Durable Temporal workflow for the FinOps Swarm.

Orchestrates the full remediation lifecycle across 7 phases:
  1. Telemetry Analysis
  2. FinOps Strategy (cost/risk computation)
  3. IaC Generation
  4. Digital Twin Simulation (with retry loop)
  5. HITL Approval (Slack + Temporal Signals)
  6. Remediation Execution (with rollback)
  7. Post-Apply Verification & Publish

Design principles:
  - **Idempotency**: Workflow ID = "remediation-{account}-{region}-{resource_id}"
  - **Determinism**: All branching uses workflow-internal state, never external I/O
  - **HITL via Signals**: Human approval via workflow.wait_condition with timeout
  - **Compensation / Saga**: Failed verification triggers rollback activity
  - **Retry loop**: If simulation fails, regenerate IaC (up to 3 attempts)
"""

import asyncio
import logging
from datetime import timedelta, datetime
from typing import Optional

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from finops_swarm.activities.telemetry import analyze_telemetry_activity
    from finops_swarm.activities.finops_strategy import finops_strategy_activity
    from finops_swarm.activities.iac_generator import generate_iac_activity
    from finops_swarm.activities.simulator import simulate_remediation_activity
    from finops_swarm.activities.approval import (
        request_slack_approval_activity,
        notify_approval_result_activity,
    )
    from finops_swarm.activities.remediation import (
        execute_remediation_activity,
        rollback_activity,
        verify_remediation_activity,
        publish_result_activity,
    )

logger = logging.getLogger(__name__)


@workflow.defn
class RemediationOrchestrator:
    """
    Durable, fault-tolerant workflow for the entire remediation lifecycle.

    Usage:
        handle = await client.start_workflow(
            RemediationOrchestrator.run,
            anomaly_event,
            id=f"remediation-{account}-{region}-{resource_id}",
            task_queue="finops-remediation-queue",
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
        )
    """

    def __init__(self):
        # ── HITL state (modified by signals) ──
        self._approval_status: Optional[str] = None  # "approved" | "rejected"
        self._approved_by: Optional[str] = None
        self._rejection_reason: Optional[str] = None
        self._approved_at: Optional[str] = None

        # ── Pipeline state ──
        self._current_phase: str = "initialized"
        self._resource_id: str = ""
        self._correlation_id: str = ""
        self._account_id: str = ""
        self._region: str = ""
        self._retry_count: int = 0
        self._errors: list[str] = []

    # ═══════════════════════════════════════════════════════════
    #  Signals (Human-in-the-Loop)
    # ═══════════════════════════════════════════════════════════

    @workflow.signal
    async def approve(self, approved_by: str) -> None:
        """Signal: Human approves the remediation."""
        self._approval_status = "approved"
        self._approved_by = approved_by
        self._approved_at = datetime.utcnow().isoformat()
        workflow.logger.info(f"Remediation approved by {approved_by}")

    @workflow.signal
    async def reject(self, approved_by: str, reason: str = "") -> None:
        """Signal: Human rejects the remediation."""
        self._approval_status = "rejected"
        self._approved_by = approved_by
        self._rejection_reason = reason or "No reason provided"
        self._approved_at = datetime.utcnow().isoformat()
        workflow.logger.info(f"Remediation rejected by {approved_by}: {reason}")

    # ═══════════════════════════════════════════════════════════
    #  Queries (Observability)
    # ═══════════════════════════════════════════════════════════

    @workflow.query
    def current_phase(self) -> str:
        """Query: Get the current pipeline phase."""
        return self._current_phase

    @workflow.query
    def approval_status(self) -> dict:
        """Query: Get the human approval status."""
        return {
            "status": self._approval_status or "pending",
            "approved_by": self._approved_by,
            "approved_at": self._approved_at,
            "rejection_reason": self._rejection_reason,
        }

    @workflow.query
    def workflow_metadata(self) -> dict:
        """Query: Get full workflow metadata for observability."""
        return {
            "correlation_id": self._correlation_id,
            "resource_id": self._resource_id,
            "account_id": self._account_id,
            "region": self._region,
            "phase": self._current_phase,
            "retry_count": self._retry_count,
            "error_count": len(self._errors),
        }

    # ═══════════════════════════════════════════════════════════
    #  Main Workflow Execution
    # ═══════════════════════════════════════════════════════════

    @workflow.run
    async def run(self, anomaly_event: dict) -> dict:
        """
        Orchestrate the full remediation pipeline.

        Args:
            anomaly_event: The raw AnomalyDetected event from Kafka.
                Expected keys:
                - eventId, eventType, timestamp, producer
                - accountId, region, resourceId
                - resourceType, anomalyCategory, severity
                - violationDetails, telemetry

        Returns:
            A result dict with outcome and metadata.
        """
        # ── Extract identifiers ────────────────────────────────
        self._correlation_id = anomaly_event.get("eventId", "")
        self._resource_id = anomaly_event.get("resourceId", "")
        self._account_id = anomaly_event.get("accountId", "")
        self._region = anomaly_event.get("region", "")

        workflow.logger.info(
            f"Starting remediation workflow for {self._resource_id} "
            f"(correlation: {self._correlation_id[:8]}...)"
        )

        # ═══════════════════════════════════════════════════════
        #  Phase 1: Telemetry Analysis
        # ═══════════════════════════════════════════════════════
        self._current_phase = "telemetry_analysis"
        telemetry_result = await workflow.execute_activity(
            analyze_telemetry_activity,
            anomaly_event,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=RetryPolicy(
                initial_interval=timedelta(seconds=5),
                maximum_attempts=3,
                non_retryable_error_types=["InvalidResourceError"],
            ),
        )

        # ═══════════════════════════════════════════════════════
        #  Phase 2: FinOps Strategy (Cost/Risk)
        # ═══════════════════════════════════════════════════════
        self._current_phase = "finops_strategy"
        finops_result = await workflow.execute_activity(
            finops_strategy_activity,
            {
                "anomaly_event": anomaly_event,
                "telemetry": telemetry_result,
            },
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=RetryPolicy(maximum_attempts=3),
        )

        # ═══════════════════════════════════════════════════════
        #  Phase 3-4: IaC Generation + Simulation (Retry Loop)
        # ═══════════════════════════════════════════════════════
        proposal = None
        simulation_result = None
        max_retries = 3

        for attempt in range(1, max_retries + 1):
            self._retry_count = attempt
            self._current_phase = f"iac_generation_{attempt}"

            # ── Phase 3: Generate IaC Proposal ────────────────
            resource_type = anomaly_event.get("resourceType", "")
            terraform_address = self._derive_terraform_address(
                self._resource_id, resource_type
            )

            iac_result = await workflow.execute_activity(
                generate_iac_activity,
                {
                    "resource_id": self._resource_id,
                    "resource_type": resource_type,
                    "terraform_resource_address": terraform_address,
                    "terraform_state": {},  # In production, fetch from TFC
                    "anomaly_category": anomaly_event.get("anomalyCategory", ""),
                },
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=RetryPolicy(maximum_attempts=2),
            )

            if not iac_result.get("success") or not iac_result.get("proposal"):
                if attempt < max_retries:
                    workflow.logger.warning(
                        f"IaC generation failed (attempt {attempt}), retrying..."
                    )
                    continue
                else:
                    return await self._finalize(
                        outcome="failed",
                        error=iac_result.get("error", "IaC generation failed after all retries"),
                    )

            proposal = iac_result["proposal"]

            # ── Phase 4: Digital Twin Simulation ──────────────
            self._current_phase = f"simulation_{attempt}"
            sim_result = await workflow.execute_activity(
                simulate_remediation_activity,
                {
                    "proposal": proposal,
                    "terraform_state": {},
                    "mode": "local",
                },
                start_to_close_timeout=timedelta(minutes=10),
                retry_policy=RetryPolicy(maximum_attempts=1),
            )

            if sim_result.get("can_proceed"):
                simulation_result = sim_result.get("simulation")
                workflow.logger.info(f"Simulation PASSED on attempt {attempt}")
                break
            else:
                error_msg = sim_result.get("error", "Simulation failed")
                self._errors.append(f"Attempt {attempt}: {error_msg}")
                workflow.logger.warning(
                    f"Simulation FAILED (attempt {attempt}/{max_retries}): {error_msg}"
                )
                if attempt >= max_retries:
                    return await self._finalize(
                        outcome="failed",
                        error=f"Simulation failed after {max_retries} attempts. "
                              f"Last error: {error_msg}",
                    )

        # ═══════════════════════════════════════════════════════
        #  Phase 5: HITL Approval (Slack + Temporal Signal)
        # ═══════════════════════════════════════════════════════
        self._current_phase = "hitl_approval"

        # Build approval data from all prior phases
        approval_data = {
            "correlation_id": self._correlation_id,
            "workflow_id": workflow.info.workflow_id,
            "resource_id": self._resource_id,
            "resource_type": anomaly_event.get("resourceType", ""),
            "anomaly_category": anomaly_event.get("anomalyCategory", ""),
            "severity": anomaly_event.get("severity", "medium"),
            "violation_details": anomaly_event.get("violationDetails", {}),
            "projected_monthly_savings": finops_result.get("monthly_savings", 0.0),
            "projected_annual_savings": finops_result.get("monthly_savings", 0.0) * 12,
            "risk_score": finops_result.get("risk_score", 0.5),
            "risk_factors": finops_result.get("risk_factors", []),
            "current_config": finops_result.get("current_config", "unknown"),
            "target_config": finops_result.get("target_config", "unknown"),
            "simulation_passed": simulation_result is not None,
            "simulation_risks": (simulation_result or {}).get("risk_flags", []),
            "compute_optimizer_rec": anomaly_event.get("computeOptimizerRec"),
            "detected_at": anomaly_event.get("timestamp", ""),
        }

        # Send Slack approval card (fire-and-forget style for speed)
        slack_result = await workflow.execute_activity(
            request_slack_approval_activity,
            approval_data,
            start_to_close_timeout=timedelta(seconds=15),
        )

        # Wait for human signal (up to 72 hours)
        APPROVAL_TIMEOUT_HOURS = 72
        try:
            await workflow.wait_condition(
                lambda: self._approval_status is not None,
                timeout=timedelta(hours=APPROVAL_TIMEOUT_HOURS),
            )
        except asyncio.TimeoutError:
            self._approval_status = "expired"
            self._approved_at = datetime.utcnow().isoformat()
            self._rejection_reason = (
                f"Approval timed out after {APPROVAL_TIMEOUT_HOURS}h"
            )

        # If rejected or expired, notify and stop
        if self._approval_status != "approved":
            await workflow.execute_activity(
                notify_approval_result_activity,
                {
                    "channel": slack_result.get("channel", ""),
                    "message_ts": slack_result.get("ts", ""),
                    "resource_id": self._resource_id,
                    "status": self._approval_status,
                    "approved_by": self._approved_by,
                    "rejection_reason": self._rejection_reason,
                },
                start_to_close_timeout=timedelta(seconds=10),
            )
            return await self._finalize(
                outcome=self._approval_status or "unknown",
                error=self._rejection_reason,
            )

        # ═══════════════════════════════════════════════════════
        #  Phase 6: Remediation Execution (with rollback)
        # ═══════════════════════════════════════════════════════
        self._current_phase = "remediation_execution"
        exec_result = await workflow.execute_activity(
            execute_remediation_activity,
            {
                "proposals": [proposal] if proposal else [],
                "correlation_id": self._correlation_id,
                "resource_id": self._resource_id,
                "workspace_id": f"ws-{self._account_id}",
                "resource_type": anomaly_event.get("resourceType", "ec2_instance"),
            },
            start_to_close_timeout=timedelta(minutes=30),
            retry_policy=RetryPolicy(
                maximum_attempts=1,  # Rollback instead of retry
            ),
        )

        # ═══════════════════════════════════════════════════════
        #  Phase 7: Post-Apply Verification
        # ═══════════════════════════════════════════════════════
        if exec_result.get("success"):
            self._current_phase = "verification"
            verification = await workflow.execute_activity(
                verify_remediation_activity,
                {
                    "resource_id": self._resource_id,
                    "resource_type": anomaly_event.get("resourceType", ""),
                },
                start_to_close_timeout=timedelta(minutes=5),
            )

            if not verification.get("healthy", False):
                # Verification failed — trigger rollback!
                workflow.logger.warning(
                    f"Verification failed for {self._resource_id}, rolling back..."
                )
                await workflow.execute_activity(
                    rollback_activity,
                    {
                        "proposals": [proposal] if proposal else [],
                        "correlation_id": self._correlation_id,
                        "snapshot_key": exec_result.get("snapshot_key"),
                        "workspace_id": f"ws-{self._account_id}",
                    },
                    start_to_close_timeout=timedelta(minutes=30),
                )
                return await self._finalize(
                    outcome="rolled_back",
                    error="Remediation applied but verification failed — rolled back",
                )

        if not exec_result.get("success"):
            # Apply itself failed — rollback
            await workflow.execute_activity(
                rollback_activity,
                {
                    "proposals": [proposal] if proposal else [],
                    "correlation_id": self._correlation_id,
                    "snapshot_key": exec_result.get("snapshot_key"),
                    "workspace_id": f"ws-{self._account_id}",
                },
                start_to_close_timeout=timedelta(minutes=30),
            )
            return await self._finalize(
                outcome="rolled_back",
                error=exec_result.get("error_details", "Apply failed — rolled back"),
            )

        # ═══════════════════════════════════════════════════════
        #  Success path
        # ═══════════════════════════════════════════════════════
        return await self._finalize(outcome="completed", error=None)

    # ═══════════════════════════════════════════════════════════
    #  Internal Helpers
    # ═══════════════════════════════════════════════════════════

    async def _finalize(self, outcome: str, error: Optional[str]) -> dict:
        """
        Publish final result and return summary.

        Args:
            outcome: One of "completed", "rolled_back", "failed", "rejected", "expired".
            error: Optional error description.
        """
        self._current_phase = outcome

        result_data = {
            "correlation_id": self._correlation_id,
            "resource_id": self._resource_id,
            "outcome": outcome,
            "error": error,
            "retry_count": self._retry_count,
            "errors": self._errors,
            "approved_by": self._approved_by,
            "approved_at": self._approved_at,
        }

        await workflow.execute_activity(
            publish_result_activity,
            result_data,
            start_to_close_timeout=timedelta(seconds=10),
        )

        workflow.logger.info(
            f"Remediation {outcome} for {self._resource_id}: "
            f"{error or 'ok'}"
        )
        return result_data

    @staticmethod
    def _derive_terraform_address(resource_id: str, resource_type: str) -> str:
        """
        Derive a Terraform resource address from an AWS resource ID.

        Examples:
          - i-0abc123, ec2_instance → aws_instance.i-0abc123
          - vol-0abc123, ebs_volume → aws_ebs_volume.vol-0abc123
        """
        resource_id_short = resource_id.split("/")[-1].split(":")[-1]
        tf_type_map = {
            "ec2_instance": "aws_instance",
            "ebs_volume": "aws_ebs_volume",
            "rds_instance": "aws_db_instance",
        }
        tf_type = tf_type_map.get(resource_type, f"aws_{resource_type}")
        return f"{tf_type}.{resource_id_short}"
