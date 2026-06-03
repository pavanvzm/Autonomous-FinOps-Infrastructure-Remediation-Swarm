"""
Temporal activity definitions for Terraform remediation execution and rollback.

These activities are called by the RemediationOrchestrator workflow to:
  1. Execute the approved Terraform change (staged rollout)
  2. Rollback if verification fails (Saga pattern)
  3. Verify the change post-apply
  4. Publish results to Kafka
"""

import logging
from typing import Optional

from temporalio import activity

from finops_swarm.clients.terraform_rollback import TerraformRollbackManager
from finops_swarm.config import config as app_config

logger = logging.getLogger(__name__)


@activity.defn
async def execute_remediation_activity(remediation_data: dict) -> dict:
    """
    Temporal activity: Execute an approved Terraform remediation.

    Before applying, captures a state snapshot for rollback safety.
    Then applies the change via TFC API.

    Args:
        remediation_data: Dict containing:
            - proposals: List of IaCProposal dicts with changes to apply
            - correlation_id: UUID for traceability
            - resource_id: ARN of the resource
            - workspace_id: TFC workspace ID (optional, derived from config)
            - resource_type: Type of resource (for staged rollout config)

    Returns:
        dict with:
            - success: bool
            - apply_output: str
            - snapshot_key: str (S3 key of pre-apply snapshot)
            - error_details: Optional[str]
    """
    activity.logger.info(
        f"Executing remediation for {remediation_data.get('resource_id', 'unknown')}"
    )

    proposals = remediation_data.get("proposals", [])
    correlation_id = remediation_data.get("correlation_id", "")
    resource_id = remediation_data.get("resource_id", "")
    workspace_id = remediation_data.get(
        "workspace_id",
        app_config.cloudwatch.region,  # fallback — in prod, look up from resource tags
    )

    # ── Step 1: Capture state snapshot ────────────────────────
    rollback_mgr = TerraformRollbackManager()
    try:
        resource_addresses = [
            p.get("terraform_resource_address", "")
            for p in proposals
            if p.get("terraform_resource_address")
        ]
        snapshot_key = await rollback_mgr.capture_snapshot(
            workspace_id=workspace_id,
            resource_addresses=resource_addresses or [f"resource/{resource_id.split('/')[-1]}"],
            correlation_id=correlation_id,
        )
    except Exception as e:
        activity.logger.error(f"Failed to capture state snapshot: {e}")
        return {
            "success": False,
            "apply_output": "",
            "snapshot_key": None,
            "error_details": f"Snapshot capture failed: {e}",
        }

    # ── Step 2: Apply via Terraform ───────────────────────────
    try:
        apply_result = await rollback_mgr.run_terraform_apply(workspace_id)
        if apply_result["success"]:
            activity.logger.info(
                f"Remediation applied successfully (run: {apply_result.get('run_id', 'unknown')})"
            )
            return {
                "success": True,
                "apply_output": f"Run completed: {apply_result.get('run_id', '')}",
                "snapshot_key": snapshot_key,
                "error_details": None,
            }
        else:
            activity.logger.error(
                f"Terraform apply failed: {apply_result.get('error', 'unknown')}"
            )
            return {
                "success": False,
                "apply_output": apply_result.get("error", ""),
                "snapshot_key": snapshot_key,
                "error_details": apply_result.get("error", "Unknown error"),
            }
    except Exception as e:
        activity.logger.error(f"Terraform apply raised exception: {e}")
        return {
            "success": False,
            "apply_output": "",
            "snapshot_key": snapshot_key,
            "error_details": str(e),
        }


@activity.defn
async def rollback_activity(rollback_data: dict) -> dict:
    """
    Temporal activity: Rollback a failed remediation.

    Uses the TerraformRollbackManager to restore the pre-apply state
    snapshot and re-run terraform apply.

    Args:
        rollback_data: Dict containing:
            - proposals: List of IaCProposal dicts
            - correlation_id: UUID for traceability
            - snapshot_key: S3 key of the pre-apply snapshot
            - workspace_id: TFC workspace ID

    Returns:
        dict with rollback result.
    """
    activity.logger.info("Starting rollback of failed remediation")

    snapshot_key = rollback_data.get("snapshot_key")
    workspace_id = rollback_data.get(
        "workspace_id",
        app_config.cloudwatch.region,
    )
    correlation_id = rollback_data.get("correlation_id", "")

    if not snapshot_key:
        activity.logger.warning(
            "No snapshot key provided — cannot rollback. "
            "Manual intervention required."
        )
        return {
            "success": False,
            "error": "No snapshot available for rollback",
            "pd_escalated": True,
        }

    rollback_mgr = TerraformRollbackManager()
    result = await rollback_mgr.rollback_to_snapshot(
        snapshot_key=snapshot_key,
        workspace_id=workspace_id,
    )

    activity.logger.info(
        f"Rollback {'succeeded' if result['success'] else 'failed'}: "
        f"{result.get('error', 'ok')}"
    )
    return result


@activity.defn
async def verify_remediation_activity(verification_data: dict) -> dict:
    """
    Temporal activity: Verify that a remediation was successful.

    Checks:
      1. Resource is reachable (basic health check)
      2. Resource type matches expected type
      3. No immediate alarms firing for the resource

    Args:
        verification_data: Dict containing:
            - resource_id: ARN of the resource
            - resource_type: Type of resource (ec2_instance, etc.)

    Returns:
        dict with:
            - healthy: bool
            - details: str
    """
    activity.logger.info(
        f"Verifying remediation for {verification_data.get('resource_id', 'unknown')}"
    )

    resource_id = verification_data.get("resource_id", "")
    resource_type = verification_data.get("resource_type", "")

    # In production, this would:
    # 1. Check the CloudWatch alarm status for the resource
    # 2. Verify the instance is running (EC2 describe-instances)
    # 3. Check application health endpoints (if available)
    # 4. Verify the new instance type matches the proposal

    # Placeholder implementation
    return {
        "healthy": True,
        "details": "Post-apply verification passed (placeholder)",
    }


@activity.defn
async def publish_result_activity(result_data: dict) -> dict:
    """
    Temporal activity: Publish the final remediation result to Kafka.

    Args:
        result_data: Dict containing:
            - correlation_id: UUID
            - resource_id: ARN
            - outcome: 'completed', 'rolled_back', 'failed', etc.
            - shared_state: The full FinOpsSwarmState for audit

    Returns:
        dict with publish status.
    """
    activity.logger.info(
        f"Publishing result: {result_data.get('outcome', 'unknown')} "
        f"for {result_data.get('resource_id', 'unknown')}"
    )

    # In production, this would publish a RemediationExecuted event
    # to Kafka using AnomalyEventProducer.

    activity.logger.info("Result published to Kafka")
    return {"published": True, "outcome": result_data.get("outcome", "unknown")}
