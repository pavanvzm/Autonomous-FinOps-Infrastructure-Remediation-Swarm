"""
Slack Block Kit builder for the FinOps Swarm HITL approval card.

Generates rich, interactive Slack messages using Block Kit blocks.
The card shows:
  1. Header: "FinOps Remediation Request" with severity indicator
  2. Proposed change (resource, from → to)
  3. Projected savings (monthly + annual)
  4. Risk score with color-coded severity badge
  5. Simulation results summary
  6. Context metadata (resource ARN, detected at, workflow ID)
  7. Approve / Reject buttons
"""

import json
from datetime import datetime
from typing import Optional

from finops_swarm.models.schemas import (
    AnomalyCategory,
    ComputeOptimizerRecommendation,
    Severity,
    ViolationDetails,
)


# ═══════════════════════════════════════════════════════════════
#  Public Builder
# ═══════════════════════════════════════════════════════════════


def build_approval_card(
    correlation_id: str,
    workflow_id: str,
    resource_id: str,
    resource_type: str,
    anomaly_category: AnomalyCategory,
    severity: Severity,
    violation_details: ViolationDetails,
    projected_monthly_savings: float,
    projected_annual_savings: float,
    risk_score: float,
    risk_factors: list[str],
    current_config: str,
    target_config: str,
    simulation_passed: bool,
    simulation_risks: Optional[list[dict]] = None,
    compute_optimizer_rec: Optional[ComputeOptimizerRecommendation] = None,
    detected_at: Optional[str] = None,
) -> list[dict]:
    """
    Build a complete Slack Block Kit payload for the approval card.

    This produces a rich interactive message with:
      - Header with emoji status
      - Proposed change summary
      - Financial impact (savings)
      - Risk assessment with color badge
      - Simulation results
      - Compute Optimizer enrichment
      - Approve / Reject buttons

    Args:
        correlation_id: UUID linking all events in this pipeline.
        workflow_id: Temporal workflow ID for signal dispatch.
        resource_id: ARN of the resource to remediate.
        resource_type: Type of resource (ec2_instance, ebs_volume, etc.).
        anomaly_category: Category of the detected anomaly.
        severity: Severity level (critical, high, medium, low).
        violation_details: Details of the metric violation.
        projected_monthly_savings: Expected monthly cost savings in USD.
        projected_annual_savings: Expected annual cost savings in USD.
        risk_score: Risk score from 0.0 (safe) to 1.0 (dangerous).
        risk_factors: List of risk factor descriptions.
        current_config: Current resource configuration (e.g., "m5.xlarge").
        target_config: Proposed target configuration (e.g., "m5.large").
        simulation_passed: Whether the digital twin simulation passed.
        simulation_risks: Optional list of risks identified during simulation.
        compute_optimizer_rec: Optional Compute Optimizer recommendation data.
        detected_at: ISO 8601 timestamp of when the anomaly was detected.

    Returns:
        A list of Block Kit block dicts ready to send via chat.postMessage.
    """
    blocks: list[dict] = []

    # ── Block 1: Header ──────────────────────────────────────
    severity_emoji = _severity_emoji(severity)
    blocks.append({
        "type": "header",
        "text": {
            "type": "plain_text",
            "text": f"{severity_emoji} FinOps Remediation: {_resource_label(resource_type)}",
            "emoji": True,
        },
    })

    # ── Block 2: Description / Change Summary ────────────────
    action_verb = "Downsize" if anomaly_category in (
        AnomalyCategory.UNDERUTILIZED_CPU,
        AnomalyCategory.OVERPROVISIONED_INSTANCE,
    ) else "Delete" if anomaly_category == AnomalyCategory.UNATTACHED_VOLUME else "Modify"

    blocks.append({
        "type": "section",
        "text": {
            "type": "mrkdwn",
            "text": (
                f"*Proposed Action:* {action_verb} `{resource_id.split('/')[-1]}`\n"
                f"*Category:* `{anomaly_category.value.replace('_', ' ').title()}`\n"
                f"*Change:* `{current_config}` → `{target_config}`"
            ),
        },
    })

    # ── Block 3: Financial Impact ────────────────────────────
    savings_color = _savings_color(projected_monthly_savings)
    blocks.append({"type": "divider"})
    blocks.append({
        "type": "section",
        "text": {
            "type": "mrkdwn",
            "text": (
                f":moneybag: *Projected Savings*\n"
                f"• Monthly: *${projected_monthly_savings:,.2f}* {savings_color}\n"
                f"• Annual:  *${projected_annual_savings:,.2f}* {savings_color}"
            ),
        },
    })

    # ── Block 4: Risk Assessment ─────────────────────────────
    risk_emoji, risk_label = _risk_level(risk_score)
    blocks.append({"type": "divider"})
    risk_text = f"{risk_emoji} *Risk Score:* {risk_label} (`{risk_score:.2f}`)\n"
    if risk_factors:
        for factor in risk_factors[:3]:  # Show top 3 risk factors
            risk_text += f"• _{factor}_\n"
    blocks.append({
        "type": "section",
        "text": {"type": "mrkdwn", "text": risk_text.strip()},
    })

    # ── Block 5: Simulation Results ──────────────────────────
    blocks.append({"type": "divider"})
    if simulation_passed:
        sim_text = (
            ":white_check_mark: *Simulation:* PASSED\n"
            "_The digital twin validated this change with no state conflicts._"
        )
    else:
        sim_text = (
            ":warning: *Simulation:* FAILED\n"
            "_The digital twin detected issues. Manual review required._"
        )

    if simulation_risks:
        sim_text += "\n*Identified Risks:*\n"
        for risk in simulation_risks[:2]:
            cat = risk.get("category", "unknown").title()
            desc = risk.get("description", "")
            sim_text += f"• `{cat}` — {desc}\n"

    blocks.append({
        "type": "section",
        "text": {"type": "mrkdwn", "text": sim_text.strip()},
    })

    # ── Block 6: Compute Optimizer (if available) ────────────
    if compute_optimizer_rec:
        blocks.append({"type": "divider"})
        co_finding = compute_optimizer_rec.finding.value
        co_emoji = ":robot_face:"
        co_text = (
            f"{co_emoji} *AWS Compute Optimizer:* `{co_finding}`\n"
        )
        if compute_optimizer_rec.recommended_instance_type:
            co_text += (
                f"Recommends: `{compute_optimizer_rec.current_instance_type}` → "
                f"`{compute_optimizer_rec.recommended_instance_type}`\n"
            )
        if compute_optimizer_rec.reason_codes:
            co_text += f"Reasons: `{', '.join(compute_optimizer_rec.reason_codes)}`\n"
        blocks.append({
            "type": "section",
            "text": {"type": "mrkdwn", "text": co_text.strip()},
        })

    # ── Block 7: Context / Metadata ──────────────────────────
    detected_str = detected_at or datetime.utcnow().isoformat() + "Z"
    blocks.append({"type": "divider"})
    blocks.append({
        "type": "context",
        "elements": [
            {
                "type": "mrkdwn",
                "text": (
                    f":bust_in_silhouette: Resource: `{resource_id}` | "
                    f":calendar: Detected: `{detected_str}` | "
                    f":hash: WF: `{workflow_id[:24]}...`"
                ),
            },
        ],
    })

    # ── Block 8: Approve / Reject Buttons ────────────────────
    blocks.append({"type": "divider"})
    blocks.append({
        "type": "actions",
        "block_id": f"approval_actions_{correlation_id[:8]}",
        "elements": [
            {
                "type": "button",
                "text": {
                    "type": "plain_text",
                    "text": "✅ Approve",
                    "emoji": True,
                },
                "style": "primary",
                "value": json.dumps({
                    "action": "approve",
                    "correlation_id": correlation_id,
                    "workflow_id": workflow_id,
                }),
                "action_id": f"finops_approve_{correlation_id[:8]}",
                "confirm": {
                    "title": {"type": "plain_text", "text": "Approve Remediation?"},
                    "text": {
                        "type": "mrkdwn",
                        "text": (
                            f"This will apply the proposed change to `{resource_id.split('/')[-1]}`. "
                            f"Estimated savings: *${projected_monthly_savings:,.2f}/mo*. "
                            f"Risk score: *{risk_score:.2f}*. Proceed?"
                        ),
                    },
                    "confirm": {"type": "plain_text", "text": "Approve"},
                    "deny": {"type": "plain_text", "text": "Cancel"},
                    "style": "primary",
                },
            },
            {
                "type": "button",
                "text": {
                    "type": "plain_text",
                    "text": "❌ Reject",
                    "emoji": True,
                },
                "style": "danger",
                "value": json.dumps({
                    "action": "reject",
                    "correlation_id": correlation_id,
                    "workflow_id": workflow_id,
                }),
                "action_id": f"finops_reject_{correlation_id[:8]}",
            },
        ],
    })

    return blocks


# ═══════════════════════════════════════════════════════════════
#  Update / Replacement Cards
# ═══════════════════════════════════════════════════════════════


def build_approved_card(
    approved_by: str,
    resource_id: str,
    workflow_id: str,
) -> list[dict]:
    """Build a replacement card showing the remediation was approved."""
    return [
        {
            "type": "header",
            "text": {
                "type": "plain_text",
                "text": "✅ Remediation Approved",
                "emoji": True,
            },
        },
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": (
                    f"Approved by `<@{approved_by}>`\n"
                    f"Resource: `{resource_id.split('/')[-1]}`\n"
                    f"Workflow: `{workflow_id[:24]}...`\n\n"
                    "_Proceeding with Terraform apply..._"
                ),
            },
        },
    ]


def build_rejected_card(
    rejected_by: str,
    reason: Optional[str],
    resource_id: str,
) -> list[dict]:
    """Build a replacement card showing the remediation was rejected."""
    reason_text = f"Reason: _{reason}_" if reason else "_No reason provided._"
    return [
        {
            "type": "header",
            "text": {
                "type": "plain_text",
                "text": "❌ Remediation Rejected",
                "emoji": True,
            },
        },
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": (
                    f"Rejected by `<@{rejected_by}>`\n"
                    f"Resource: `{resource_id.split('/')[-1]}`\n\n"
                    f"{reason_text}"
                ),
            },
        },
    ]


def build_expired_card(resource_id: str) -> list[dict]:
    """Build a card showing the approval request expired."""
    return [
        {
            "type": "header",
            "text": {
                "type": "plain_text",
                "text": "⏰ Approval Request Expired",
                "emoji": True,
            },
        },
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": (
                    f"No response received within the 72-hour window.\n"
                    f"Resource: `{resource_id.split('/')[-1]}`\n\n"
                    "_The remediation has been skipped. The resource will be "
                    "re-evaluated on the next scan cycle._"
                ),
            },
        },
    ]


def build_error_card(resource_id: str, error_message: str) -> list[dict]:
    """Build a card showing an error occurred during execution."""
    return [
        {
            "type": "header",
            "text": {
                "type": "plain_text",
                "text": "🚨 Remediation Failed",
                "emoji": True,
            },
        },
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": (
                    f"Resource: `{resource_id.split('/')[-1]}`\n\n"
                    f"*Error:*\n```\n{error_message[:500]}\n```\n"
                    "_On-call SRE has been notified._"
                ),
            },
        },
    ]


# ═══════════════════════════════════════════════════════════════
#  Helpers
# ═══════════════════════════════════════════════════════════════


def _severity_emoji(severity: Severity) -> str:
    """Map severity level to an emoji for the header."""
    mapping = {
        Severity.CRITICAL: ":red_circle:",
        Severity.HIGH: ":large_orange_diamond:",
        Severity.MEDIUM: ":large_yellow_circle:",
        Severity.LOW: ":large_blue_circle:",
    }
    return mapping.get(severity, ":white_circle:")


def _risk_level(score: float) -> tuple[str, str]:
    """Map risk score to (emoji, label)."""
    if score >= 0.7:
        return ":red_circle:", "*HIGH RISK*"
    elif score >= 0.4:
        return ":large_yellow_circle:", "*MEDIUM RISK*"
    else:
        return ":large_green_circle:", "*LOW RISK*"


def _savings_color(monthly_savings: float) -> str:
    """Return a visual indicator for savings magnitude."""
    if monthly_savings >= 1000:
        return ":fire:"
    elif monthly_savings >= 100:
        return ":dollar:"
    elif monthly_savings > 0:
        return ":money_with_wings:"
    return ":grey_question:"


def _resource_label(resource_type: str) -> str:
    """Map resource type to a human-readable label."""
    mapping = {
        "ec2_instance": "EC2 Instance",
        "ebs_volume": "EBS Volume",
        "rds_instance": "RDS Instance",
        "elasticache_cluster": "ElastiCache Cluster",
        "elb": "Load Balancer",
        "nat_gateway": "NAT Gateway",
        "lambda_function": "Lambda Function",
        "dynamodb_table": "DynamoDB Table",
    }
    return mapping.get(resource_type, resource_type.replace("_", " ").title())
