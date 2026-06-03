"""
Anomaly detection rules for each resource type.

Each rule is a pure function that takes metric data and configuration,
and returns a DetectionResult if an anomaly is found (or None if the
resource is healthy).

Rules are designed to be:
  - Composable: run independently and combine results upstream
  - Deterministic: same input → same output (no side effects)
  - Testable: no I/O dependencies
"""

import statistics
from datetime import datetime, timedelta, timezone
from typing import Optional

from finops_swarm.config import DetectionConfig
from finops_swarm.models.schemas import (
    AnomalyCategory,
    DetectionResult,
    MetricDataPoint,
    ResourceType,
    Severity,
    TelemetryData,
    ViolationDetails,
)


# ═══════════════════════════════════════════════════════════════
#  Underutilized CPU (EC2)
# ═══════════════════════════════════════════════════════════════


def check_underutilized_cpu(
    resource_id: str,
    datapoints: list[MetricDataPoint],
    telemetry: TelemetryData,
    config: DetectionConfig,
) -> Optional[DetectionResult]:
    """
    Detect EC2 instances with CPU utilization below threshold
    for the specified duration.

    Heuristics:
      1. Compute the average CPU over the full lookback window.
      2. Check if average < cpu_underutilized_threshold.
      3. If the instance had a recent CPU burst (> recent_peak_max %)
         in the last 24h, skip (it's not truly idle).
      4. If all checks pass, return an actionable DetectionResult.
    """
    if not datapoints:
        return None

    # Compute overall average CPU
    avg_cpu = statistics.mean(dp.value for dp in datapoints)

    if avg_cpu >= config.cpu_underutilized_threshold:
        return None  # Not underutilized

    # Check for recent CPU burst (last 24 hours)
    now = datetime.now(timezone.utc)
    cutoff_24h = now - timedelta(hours=24)
    recent_datapoints = [
        dp for dp in datapoints
        if dp.timestamp.astimezone(timezone.utc) >= cutoff_24h
    ]

    if recent_datapoints:
        peak_24h = max(dp.value for dp in recent_datapoints)
        if peak_24h > config.cpu_recent_peak_max:
            return DetectionResult(
                resource_id=resource_id,
                resource_type=ResourceType.EC2_INSTANCE,
                anomaly_category=AnomalyCategory.UNDERUTILIZED_CPU,
                severity=Severity.LOW,  # Recent burst means risky to downsize
                violation_details=ViolationDetails(
                    metric_name="CPUUtilization",
                    threshold=config.cpu_underutilized_threshold,
                    actual_value=round(avg_cpu, 2),
                    violation_duration_hours=config.cpu_violation_days * 24,
                    peak_usage_last_week=_peak_last_7d(datapoints),
                ),
                telemetry=telemetry,
                is_actionable=False,
                skip_reason=(
                    f"Recent CPU burst to {peak_24h:.1f}% within last 24h. "
                    f"Wait until traffic pattern stabilizes."
                ),
            )

    # Determine severity based on how extreme the underutilization is
    severity = _cpu_severity(avg_cpu)

    return DetectionResult(
        resource_id=resource_id,
        resource_type=ResourceType.EC2_INSTANCE,
        anomaly_category=AnomalyCategory.UNDERUTILIZED_CPU,
        severity=severity,
        violation_details=ViolationDetails(
            metric_name="CPUUtilization",
            threshold=config.cpu_underutilized_threshold,
            actual_value=round(avg_cpu, 2),
            violation_duration_hours=_estimate_duration_hours(datapoints),
            peak_usage_last_week=_peak_last_7d(datapoints),
        ),
        telemetry=telemetry,
        is_actionable=True,
    )


def _cpu_severity(avg_cpu: float) -> Severity:
    """Map CPU utilization to severity level."""
    if avg_cpu < 1.0:
        return Severity.CRITICAL
    if avg_cpu < 2.0:
        return Severity.HIGH
    if avg_cpu < 3.5:
        return Severity.MEDIUM
    return Severity.LOW


def _estimate_duration_hours(datapoints: list[MetricDataPoint]) -> int:
    """Estimate how many hours of data we have."""
    if len(datapoints) < 2:
        return 0
    timestamps = [dp.timestamp for dp in datapoints]
    span = max(timestamps) - min(timestamps)
    return int(span.total_seconds() // 3600)


def _peak_last_7d(datapoints: list[MetricDataPoint]) -> Optional[float]:
    """Compute peak CPU in the last 7 days."""
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(days=7)
    recent = [
        dp for dp in datapoints
        if dp.timestamp.astimezone(timezone.utc) >= cutoff
    ]
    if not recent:
        return None
    return round(max(dp.value for dp in recent), 2)


# ═══════════════════════════════════════════════════════════════
#  Unattached EBS Volumes
# ═══════════════════════════════════════════════════════════════


def check_unattached_ebs_volume(
    resource_id: str,
    volume_state: str,
    telemetry: TelemetryData,
    config: DetectionConfig,
    size_gb: int = 0,
) -> Optional[DetectionResult]:
    """
    Detect EBS volumes that are not attached to any instance.

    Unattached volumes still incur storage costs but provide no value.
    They are safe to snapshot and delete.
    """
    if volume_state not in config.ebs_unattached_statuses:
        return None

    # Estimate monthly cost for unattached gp3 volumes (~$0.08/GB-month)
    estimated_cost = size_gb * 0.08

    # Severity based on cost
    if estimated_cost > 100:
        severity = Severity.HIGH
    elif estimated_cost > 25:
        severity = Severity.MEDIUM
    else:
        severity = Severity.LOW

    return DetectionResult(
        resource_id=resource_id,
        resource_type=ResourceType.EBS_VOLUME,
        anomaly_category=AnomalyCategory.UNATTACHED_VOLUME,
        severity=severity,
        violation_details=ViolationDetails(
            metric_name="VolumeStatus",
            threshold=0,
            actual_value=1,  # 1 = unattached
            violation_duration_hours=24 * 7,  # Assume at least a week
        ),
        telemetry=telemetry,
        is_actionable=True,
    )


# ═══════════════════════════════════════════════════════════════
#  Idle RDS Instances
# ═══════════════════════════════════════════════════════════════


def check_idle_rds(
    resource_id: str,
    database_connections_datapoints: list[MetricDataPoint],
    telemetry: TelemetryData,
    config: DetectionConfig,
) -> Optional[DetectionResult]:
    """
    Detect RDS instances with very low connection counts.

    An RDS instance with < `rds_idle_connections_threshold` average
    connections is likely idle and could be downsized or stopped.
    """
    if not database_connections_datapoints:
        return None

    avg_connections = statistics.mean(
        dp.value for dp in database_connections_datapoints
    )

    if avg_connections >= config.rds_idle_connections_threshold:
        return None

    return DetectionResult(
        resource_id=resource_id,
        resource_type=ResourceType.RDS_INSTANCE,
        anomaly_category=AnomalyCategory.IDLE_RDS,
        severity=Severity.MEDIUM,
        violation_details=ViolationDetails(
            metric_name="DatabaseConnections",
            threshold=float(config.rds_idle_connections_threshold),
            actual_value=round(avg_connections, 1),
            violation_duration_hours=config.rds_idle_lookback_days * 24,
        ),
        telemetry=telemetry,
        is_actionable=True,
    )
