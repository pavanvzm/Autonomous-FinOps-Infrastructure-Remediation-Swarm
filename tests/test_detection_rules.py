"""
Tests for the anomaly detection rules in detection/rules.py.
"""

from datetime import datetime, timezone

import pytest

from finops_swarm.config import DetectionConfig
from finops_swarm.detection import rules
from finops_swarm.models.schemas import (
    AnomalyCategory,
    ResourceType,
    Severity,
)


class TestUnderutilizedCPU:
    """Tests for the CPU underutilization detection rule."""

    def test_detects_low_cpu(self, low_cpu_datapoints, sample_telemetry_ec2):
        """Should detect an anomaly for consistently low CPU."""
        config = DetectionConfig()

        result = rules.check_underutilized_cpu(
            resource_id="arn:aws:ec2:us-east-1:123456789012:instance/i-test",
            datapoints=low_cpu_datapoints,
            telemetry=sample_telemetry_ec2,
            config=config,
        )

        assert result is not None
        assert result.resource_type == ResourceType.EC2_INSTANCE
        assert result.anomaly_category == AnomalyCategory.UNDERUTILIZED_CPU
        assert result.is_actionable is True
        assert result.violation_details.actual_value < 5.0

    def test_no_anomaly_for_high_cpu(self, high_cpu_datapoints, sample_telemetry_ec2):
        """Should NOT detect an anomaly for consistently high CPU."""
        config = DetectionConfig()

        result = rules.check_underutilized_cpu(
            resource_id="arn:aws:ec2:us-east-1:123456789012:instance/i-test",
            datapoints=high_cpu_datapoints,
            telemetry=sample_telemetry_ec2,
            config=config,
        )

        assert result is None

    def test_skips_recent_burst(
        self, recent_burst_datapoints, sample_telemetry_ec2
    ):
        """Should flag as non-actionable if CPU burst recently."""
        config = DetectionConfig(cpu_recent_peak_max=50.0)

        result = rules.check_underutilized_cpu(
            resource_id="arn:aws:ec2:us-east-1:123456789012:instance/i-test",
            datapoints=recent_burst_datapoints,
            telemetry=sample_telemetry_ec2,
            config=config,
        )

        assert result is not None
        assert result.is_actionable is False
        assert result.skip_reason is not None
        assert "recent CPU burst" in result.skip_reason.lower()

    def test_no_datapoints_returns_none(self, sample_telemetry_ec2):
        """Should return None if no datapoints provided."""
        config = DetectionConfig()

        result = rules.check_underutilized_cpu(
            resource_id="arn:aws:ec2:...",
            datapoints=[],
            telemetry=sample_telemetry_ec2,
            config=config,
        )

        assert result is None

    def test_severity_scaling(self, sample_telemetry_ec2):
        """
        Should assign higher severity for lower CPU utilization.
        < 1% → CRITICAL, < 2% → HIGH, < 3.5% → MEDIUM, else LOW
        """
        config = DetectionConfig()

        # Create datapoints with very low CPU (~0.5%) spread across 14 days
        now = datetime.now(timezone.utc)
        from finops_swarm.models.schemas import MetricDataPoint
        critical_cpu = [
            MetricDataPoint(
                timestamp=now - __import__('datetime').timedelta(hours=i),
                value=0.5, unit="Percent"
            )
            for i in range(100)
        ]

        result = rules.check_underutilized_cpu(
            resource_id="arn:aws:ec2:...",
            datapoints=critical_cpu,
            telemetry=sample_telemetry_ec2,
            config=config,
        )

        assert result is not None
        assert result.severity == Severity.CRITICAL


class TestUnattachedEBS:
    """Tests for the unattached EBS volume detection rule."""

    def test_detects_unattached_volume(self, sample_telemetry_ec2):
        """Should detect an unattached volume."""
        config = DetectionConfig()

        result = rules.check_unattached_ebs_volume(
            resource_id="arn:aws:ec2:us-east-1:123456789012:volume/vol-test",
            volume_state="available",
            telemetry=sample_telemetry_ec2,
            config=config,
            size_gb=100,
        )

        assert result is not None
        assert result.resource_type == ResourceType.EBS_VOLUME
        assert result.is_actionable is True

    def test_skips_attached_volume(self, sample_telemetry_ec2):
        """Should skip volumes that are in-use."""
        config = DetectionConfig()

        result = rules.check_unattached_ebs_volume(
            resource_id="arn:aws:ec2:...",
            volume_state="in-use",
            telemetry=sample_telemetry_ec2,
            config=config,
        )

        assert result is None

    def test_severity_by_size(self, sample_telemetry_ec2):
        """Larger volumes should get higher severity due to cost."""
        config = DetectionConfig()

        small = rules.check_unattached_ebs_volume(
            resource_id="arn:aws:ec2:...",
            volume_state="available",
            telemetry=sample_telemetry_ec2,
            config=config,
            size_gb=10,
        )
        large = rules.check_unattached_ebs_volume(
            resource_id="arn:aws:ec2:...",
            volume_state="available",
            telemetry=sample_telemetry_ec2,
            config=config,
            size_gb=2000,
        )

        assert small is not None
        assert large is not None
        # Larger cost should mean higher severity
        severity_ranking = {
            Severity.LOW: 0,
            Severity.MEDIUM: 1,
            Severity.HIGH: 2,
            Severity.CRITICAL: 3,
        }
        assert severity_ranking[large.severity] >= severity_ranking[small.severity]
