"""
Temporal activity definitions for the Slack HITL (Human-in-the-Loop)
Approval workflow.

These activities are called by the RemediationOrchestrator workflow to:
  1. Send the initial Slack approval card with Block Kit
  2. Notify stakeholders of the final result
  3. Handle approval timeout scenarios
"""

import logging
from datetime import datetime
from typing import Optional

from temporalio import activity

from finops_swarm.clients.slack_block_kit import (
    build_approval_card,
    build_expired_card,
    build_error_card,
)
from finops_swarm.clients.slack_client import SlackClient
from finops_swarm.config import config as app_config
from finops_swarm.models.schemas import (
    AnomalyCategory,
    ComputeOptimizerRecommendation,
    Severity,
    ViolationDetails,
)

logger = logging.getLogger(__name__)


@activity.defn
async def request_slack_approval_activity(approval_data: dict) -> dict:
    """
    Temporal activity: Send an interactive Slack approval card.

    Builds and sends a rich Block Kit message with all the remediation
    details (savings, risk, simulation) and Approve/Reject buttons.

    Args:
        approval_data: Dict containing:
            - correlation_id: UUID for traceability
            - workflow_id: Temporal workflow ID for signal dispatch
            - resource_id: ARN of the resource to remediate
            - resource_type: Type of resource
            - anomaly_category: Category of anomaly
            - severity: Severity level
            - violation_details: Violation details dict
            - projected_monthly_savings: Monthly savings in USD
            - projected_annual_savings: Annual savings in USD
            - risk_score: Risk score 0.0–1.0
            - risk_factors: List of risk factor descriptions
            - current_config: Current resource config (e.g., "m5.xlarge")
            - target_config: Target resource config (e.g., "m5.large")
            - simulation_passed: Whether simulation passed
            - simulation_risks: Optional list of simulation risks
            - compute_optimizer_rec: Optional CO rec dict
            - detected_at: ISO timestamp of detection
            - channel: Optional Slack channel override

    Returns:
        Dict with 'ts' (message timestamp) and 'channel' for the sent message.
    """
    activity.logger.info(
        f"Sending Slack approval for {approval_data.get('resource_id', 'unknown')}"
    )

    # ── Parse input data ──────────────────────────────────────
    severity = Severity(approval_data.get("severity", "medium"))
    anomaly_category = AnomalyCategory(
        approval_data.get("anomaly_category", "underutilized_cpu")
    )
    violation_details = ViolationDetails(**approval_data.get("violation_details", {}))
    co_rec_raw = approval_data.get("compute_optimizer_rec")
    compute_optimizer_rec = (
        ComputeOptimizerRecommendation(**co_rec_raw) if co_rec_raw else None
    )

    # ── Build Block Kit card ──────────────────────────────────
    blocks = build_approval_card(
        correlation_id=approval_data["correlation_id"],
        workflow_id=approval_data["workflow_id"],
        resource_id=approval_data["resource_id"],
        resource_type=approval_data.get("resource_type", "ec2_instance"),
        anomaly_category=anomaly_category,
        severity=severity,
        violation_details=violation_details,
        projected_monthly_savings=approval_data.get("projected_monthly_savings", 0.0),
        projected_annual_savings=approval_data.get("projected_annual_savings", 0.0),
        risk_score=approval_data.get("risk_score", 0.5),
        risk_factors=approval_data.get("risk_factors", []),
        current_config=approval_data.get("current_config", "unknown"),
        target_config=approval_data.get("target_config", "unknown"),
        simulation_passed=approval_data.get("simulation_passed", False),
        simulation_risks=approval_data.get("simulation_risks"),
        compute_optimizer_rec=compute_optimizer_rec,
        detected_at=approval_data.get("detected_at"),
    )

    # ── Send via Slack ────────────────────────────────────────
    slack = SlackClient(app_config.slack)
    channel = approval_data.get("channel", app_config.slack.approval_channel_id)

    result = await slack.send_approval_card(
        channel=channel,
        blocks=blocks,
        text=(
            f"FinOps Remediation: {approval_data.get('resource_id', 'unknown')} | "
            f"Save ${approval_data.get('projected_monthly_savings', 0):,.0f}/mo"
        ),
    )

    activity.logger.info(
        f"Approval card sent to {result['channel']} at ts={result['ts']}"
    )
    return result


@activity.defn
async def notify_approval_result_activity(notification_data: dict) -> dict:
    """
    Temporal activity: Notify stakeholders of the approval result.

    Updates the Slack card or sends a new message showing whether
    the remediation was approved, rejected, or expired.

    Args:
        notification_data: Dict containing:
            - channel: Slack channel ID
            - message_ts: Original message timestamp to update
            - resource_id: ARN of the resource
            - status: 'approved', 'rejected', or 'expired'
            - approved_by: Slack user ID who approved (optional)
            - rejected_by: Slack user ID who rejected (optional)
            - rejection_reason: Reason for rejection (optional)

    Returns:
        Dict with update status.
    """
    activity.logger.info(
        f"Notifying approval result: {notification_data.get('status', 'unknown')}"
    )

    slack = SlackClient(app_config.slack)
    channel = notification_data.get("channel", app_config.slack.approval_channel_id)
    message_ts = notification_data.get("message_ts", "")
    resource_id = notification_data.get("resource_id", "")
    status = notification_data.get("status", "")

    try:
        if status == "expired":
            blocks = build_expired_card(resource_id)
            await slack.update_approval_card(
                channel=channel,
                message_ts=message_ts,
                blocks=blocks,
                text="⏰ FinOps Remediation request expired",
            )
        elif status in ("rejected", "rejected_by_human"):
            # Card was already updated by the webhook handler,
            # so this is a no-op or additional notification
            pass
        elif status == "failed":
            error_msg = notification_data.get("error", "Unknown error")
            blocks = build_error_card(resource_id, error_msg)
            await slack.update_approval_card(
                channel=channel,
                message_ts=message_ts,
                blocks=blocks,
                text="🚨 FinOps Remediation failed",
            )
    except Exception as e:
        activity.logger.error(f"Failed to update Slack card for status {status}: {e}")

    return {"notified": True, "status": status}
