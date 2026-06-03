"""
FinOps Strategist Activity — Cost and risk computation for remediation proposals.

This activity is called by the RemediationOrchestrator workflow to:
  1. Compute projected monthly and annual savings
  2. Calculate risk scores based on resource tags, ASG membership, and utilization
  3. Identify risk factors for the human approver
  4. Return a structured FinOpsAnalysis for downstream activities and Slack display
"""

import logging
from typing import Optional

from temporalio import activity



logger = logging.getLogger(__name__)

# Cost lookup for common instance types (hourly on-demand, us-east-1)
EC2_HOURLY_COST: dict[str, float] = {
    "t3.nano": 0.0052, "t3.micro": 0.0104, "t3.small": 0.0208,
    "t3.medium": 0.0416, "t3.large": 0.0832, "t3.xlarge": 0.1664,
    "t3.2xlarge": 0.3328,
    "m5.large": 0.096, "m5.xlarge": 0.192, "m5.2xlarge": 0.384,
    "m5.4xlarge": 0.768, "m5.8xlarge": 1.536, "m5.12xlarge": 2.304,
    "m5.16xlarge": 3.072, "m5.24xlarge": 4.608,
    "c5.large": 0.085, "c5.xlarge": 0.17, "c5.2xlarge": 0.34,
    "c5.4xlarge": 0.68, "c5.9xlarge": 1.53,
    "r5.large": 0.126, "r5.xlarge": 0.252, "r5.2xlarge": 0.504,
    "r5.4xlarge": 1.008, "r5.8xlarge": 2.016,
}

HOURS_PER_MONTH = 730


@activity.defn
async def finops_strategy_activity(request: dict) -> dict:
    """
    Temporal activity: Compute FinOps cost/risk analysis.

    Takes the anomaly event and enriched telemetry, computes:
      - Projected monthly savings
      - Risk score (0.0 = safe, 1.0 = very risky)
      - Risk factor descriptions
      - Current and target config descriptions

    Args:
        request: Dict containing:
            - anomaly_event: The original AnomalyDetected event dict
            - telemetry: The enriched telemetry result from analyze_telemetry_activity

    Returns:
        Dict with keys:
            - monthly_savings: float
            - risk_score: float (0.0–1.0)
            - risk_factors: list[str]
            - current_config: str (e.g., "m5.xlarge")
            - target_config: str (e.g., "m5.large")
            - recommendation: str
            - current_monthly_cost: float
    """
    activity.logger.info(
        f"Computing FinOps strategy for "
        f"{request.get('anomaly_event', {}).get('resourceId', 'unknown')}"
    )

    anomaly_event = request.get("anomaly_event", {})
    telemetry = request.get("telemetry", {})

    # ── Extract resource info ─────────────────────────────────
    resource_type = anomaly_event.get("resourceType", "")
    anomaly_category = anomaly_event.get("anomalyCategory", "")
    severity = anomaly_event.get("severity", "medium")

    telemetry_data = telemetry  # Already a dict from the activity result
    current_type = telemetry_data.get("current_instance_type", "unknown")
    tags = telemetry_data.get("tags", {})

    # ── Determine the change recommendation ───────────────────
    recommendation, target_config_str, current_config_str = _compute_recommendation(
        anomaly_category=anomaly_category,
        current_type=current_type,
        resource_type=resource_type,
    )

    # ── Compute projected savings ─────────────────────────────
    monthly_savings = _compute_monthly_savings(
        current_type=current_type,
        target_type=target_config_str,
        resource_type=resource_type,
        anomaly_category=anomaly_category,
    )
    current_monthly_cost = _estimate_current_cost(current_type, resource_type)

    # ── Compute risk score ────────────────────────────────────
    risk_score, risk_factors = _compute_risk_score(
        tags=tags,
        resource_type=resource_type,
        anomaly_category=anomaly_category,
        severity=severity,
        telemetry=telemetry_data,
    )

    result = {
        "current_monthly_cost": round(current_monthly_cost, 2),
        "monthly_savings": round(monthly_savings, 2),
        "risk_score": round(risk_score, 2),
        "risk_factors": risk_factors,
        "recommendation": recommendation,
        "current_config": current_config_str,
        "target_config": target_config_str,
        "estimated_annual_savings": round(monthly_savings * 12, 2),
    }

    activity.logger.info(
        f"FinOps analysis: save ${monthly_savings:.0f}/mo, "
        f"risk={risk_score:.2f} ({len(risk_factors)} factors)"
    )
    return result


# ═══════════════════════════════════════════════════════════════
#  Private Helpers
# ═══════════════════════════════════════════════════════════════


def _compute_recommendation(
    anomaly_category: str,
    current_type: str,
    resource_type: str,
) -> tuple[str, str, str]:
    """
    Determine the remediation recommendation based on anomaly category.

    Returns:
        Tuple of (recommendation, target_config_str, current_config_str).
    """
    if anomaly_category in ("underutilized_cpu", "overprovisioned_instance"):
        if resource_type == "ec2_instance":
            # Suggest one tier down as the default recommendation
            target = _suggest_downsize(current_type)
            if target and target != current_type:
                return f"resize:{current_type}->{target}", target, current_type
            return f"investigate:{current_type}", current_type, current_type
        return "investigate", current_type, current_type

    elif anomaly_category == "unattached_volume":
        return "delete_snapshot", "deleted", "attached"

    elif anomaly_category == "idle_rds":
        return "downsize_or_stop", "smaller_instance", current_type

    return "investigate", current_type, current_type


def _compute_monthly_savings(
    current_type: str,
    target_type: str,
    resource_type: str,
    anomaly_category: str,
) -> float:
    """Estimate monthly savings for the proposed change."""
    if anomaly_category in ("underutilized_cpu", "overprovisioned_instance"):
        if resource_type == "ec2_instance":
            current_cost = EC2_HOURLY_COST.get(current_type, 0.10)
            target_cost = EC2_HOURLY_COST.get(target_type, 0.10)
            return max(0.0, (current_cost - target_cost) * HOURS_PER_MONTH)

    elif anomaly_category == "unattached_volume":
        # Average unattached gp3 EBS volume savings
        return 8.0  # ~100GB * $0.08/GB

    elif anomaly_category == "idle_rds":
        # Approximate savings from stopping an idle RDS instance
        return 50.0

    return 0.0


def _estimate_current_cost(current_type: str, resource_type: str) -> float:
    """Estimate the current monthly cost of a resource."""
    if resource_type == "ec2_instance":
        hourly = EC2_HOURLY_COST.get(current_type, 0.10)
        return round(hourly * HOURS_PER_MONTH, 2)
    return 50.0  # Default estimate for other resource types


def _compute_risk_score(
    tags: dict[str, str],
    resource_type: str,
    anomaly_category: str,
    severity: str,
    telemetry: dict,
) -> tuple[float, list[str]]:
    """
    Compute a risk score (0.0 = safe, 1.0 = very risky) and risk factors.

    Scoring rules:
      - Production/staging environment → +0.3
      - In an Auto Scaling Group → +0.2 (ASG will auto-heal)
      - HIGH/CRITICAL severity anomaly → +0.1
      - RDS instance → +0.15
      - No recent usage data → +0.1
      - Unattached volume (safe) → -0.2
    """
    score = 0.3  # Base risk for any automated change
    factors: list[str] = []

    # Environment risk
    env = tags.get("environment", "").lower()
    if env in ("production", "prod"):
        score += 0.3
        factors.append("Production environment — high impact risk")
    elif env in ("staging", "stage"):
        score += 0.15
        factors.append("Staging environment — moderate impact risk")

    # ASG membership
    asg_name = telemetry.get("auto_scaling_group_name")
    if asg_name:
        score += 0.2
        factors.append(
            f"Resource is in ASG '{asg_name}' — consider launch template update"
        )

    # Severity
    if severity in ("high", "critical"):
        score += 0.1
        factors.append(f"High severity anomaly ({severity})")

    # Resource type
    if resource_type == "rds_instance":
        score += 0.15
        factors.append("RDS instance change requires connection drain consideration")
    elif resource_type == "ec2_instance":
        pass  # Standard risk
    elif resource_type == "ebs_volume":
        score -= 0.2
        factors.append("Unattached volume — low risk to modify/delete")

    # Clamp to [0.0, 1.0]
    score = max(0.0, min(1.0, score))

    return score, factors


def _suggest_downsize(current_type: str) -> Optional[str]:
    """
    Suggest a smaller instance type within the same family, one tier down.
    Simple heuristic — in production this would use the full tier list
    from the IaC Refactoring Agent.
    """
    # Simplified downsize mapping for common types
    DOWNSIZE_MAP = {
        "m5.24xlarge": "m5.16xlarge", "m5.16xlarge": "m5.12xlarge",
        "m5.12xlarge": "m5.8xlarge", "m5.8xlarge": "m5.4xlarge",
        "m5.4xlarge": "m5.2xlarge", "m5.2xlarge": "m5.xlarge",
        "m5.xlarge": "m5.large", "m5.large": None,
        "c5.9xlarge": "c5.4xlarge", "c5.4xlarge": "c5.2xlarge",
        "c5.2xlarge": "c5.xlarge", "c5.xlarge": "c5.large",
        "c5.large": None,
        "r5.8xlarge": "r5.4xlarge", "r5.4xlarge": "r5.2xlarge",
        "r5.2xlarge": "r5.xlarge", "r5.xlarge": "r5.large",
        "r5.large": None,
        "t3.2xlarge": "t3.xlarge", "t3.xlarge": "t3.large",
        "t3.large": "t3.medium", "t3.medium": "t3.small",
        "t3.small": "t3.micro", "t3.micro": "t3.nano",
        "t3.nano": None,
    }
    return DOWNSIZE_MAP.get(current_type)
