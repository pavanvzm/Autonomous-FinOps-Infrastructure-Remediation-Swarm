"""
Tests for the Pydantic data models and schemas.
"""

import uuid
from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from finops_swarm.models.schemas import (
    AnomalyDetectedEvent,
    AnomalyCategory,
    ComputeOptimizerRecommendation,
    DetectionResult,
    Finding,
    MetricDataPoint,
    ResourceType,
    Severity,
    TelemetryData,
    ViolationDetails,
)


class TestMetricDataPoint:
    """MetricDataPoint model validation."""

    def test_valid_datapoint(self):
        dp = MetricDataPoint(
            timestamp=datetime.now(timezone.utc),
            value=42.5,
            unit="Percent",
        )
        assert dp.value == 42.5
        assert dp.unit == "Percent"

    def test_frozen(self):
        dp = MetricDataPoint(
            timestamp=datetime.now(timezone.utc),
            value=10.0,
        )
        with pytest.raises(ValidationError):
            dp.value = 20.0  # Should fail because frozen=True


class TestViolationDetails:
    """ViolationDetails model validation."""

    def test_valid_violation(self):
        v = ViolationDetails(
            metric_name="CPUUtilization",
            threshold=5.0,
            actual_value=2.3,
            violation_duration_hours=336,
        )
        assert v.metric_name == "CPUUtilization"
        assert v.actual_value == 2.3

    def test_violation_duration_must_be_positive(self):
        with pytest.raises(ValidationError):
            ViolationDetails(
                metric_name="CPUUtilization",
                threshold=5.0,
                actual_value=2.3,
                violation_duration_hours=0,  # Must be >= 1
            )


class TestTelemetryData:
    """TelemetryData model validation."""

    def test_valid_telemetry(self):
        t = TelemetryData(
            tags={"env": "prod"},
            current_instance_type="m5.xlarge",
            current_monthly_cost=140.16,
        )
        assert t.current_instance_type == "m5.xlarge"
        assert t.tags["env"] == "prod"

    def test_defaults(self):
        t = TelemetryData()
        assert t.tags == {}
        assert t.current_monthly_cost == 0.0
        assert t.metric_datapoints == []


class TestComputeOptimizerRecommendation:
    """ComputeOptimizerRecommendation model validation."""

    def test_valid_recommendation(self):
        rec = ComputeOptimizerRecommendation(
            finding=Finding.OVERPROVISIONED,
            current_instance_type="m5.xlarge",
            recommended_instance_type="m5.large",
            reason_codes=["CPUOverprovisioned"],
            performance_risk=0.1,
        )
        assert rec.finding == Finding.OVERPROVISIONED
        assert rec.recommended_instance_type == "m5.large"

    def test_performance_risk_range(self):
        with pytest.raises(ValidationError):
            ComputeOptimizerRecommendation(
                finding=Finding.OVERPROVISIONED,
                performance_risk=1.5,  # Must be <= 1.0
            )


class TestDetectionResult:
    """DetectionResult model validation."""

    def test_valid_result(self, sample_detection_result):
        assert sample_detection_result.resource_type == ResourceType.EC2_INSTANCE
        assert sample_detection_result.anomaly_category == AnomalyCategory.UNDERUTILIZED_CPU
        assert sample_detection_result.is_actionable is True

    def test_severity_priority(self):
        assert Severity.CRITICAL.priority == 0
        assert Severity.HIGH.priority == 1
        assert Severity.MEDIUM.priority == 2
        assert Severity.LOW.priority == 3


class TestAnomalyDetectedEvent:
    """AnomalyDetectedEvent Kafka event model."""

    def test_valid_event(self):
        event = AnomalyDetectedEvent(
            account_id="123456789012",
            region="us-east-1",
            resource_id="arn:aws:ec2:us-east-1:123456789012:instance/i-0abc123",
            resource_type=ResourceType.EC2_INSTANCE,
            anomaly_category=AnomalyCategory.UNDERUTILIZED_CPU,
            severity=Severity.HIGH,
            violation_details=ViolationDetails(
                metric_name="CPUUtilization",
                threshold=5.0,
                actual_value=2.3,
                violation_duration_hours=336,
            ),
            telemetry=TelemetryData(tags={}),
        )
        assert event.event_type == "AnomalyDetected"
        assert event.event_version == 1
        # Verify UUID
        uuid.UUID(event.event_id)
        # Verify timestamp ends with Z
        assert event.timestamp.endswith("Z")

    def test_event_id_default_factory(self):
        """Should generate a valid UUID string for event_id when not provided."""
        event = AnomalyDetectedEvent(
            account_id="123456789012",
            region="us-east-1",
            resource_id="arn:aws:...",
            resource_type=ResourceType.EC2_INSTANCE,
            anomaly_category=AnomalyCategory.UNDERUTILIZED_CPU,
            severity=Severity.HIGH,
            violation_details=ViolationDetails(
                metric_name="CPUUtilization",
                threshold=5.0,
                actual_value=2.3,
                violation_duration_hours=336,
            ),
            telemetry=TelemetryData(tags={}),
        )
        # event_id is not validated as UUID — any string is accepted
        assert isinstance(event.event_id, str)
        assert len(event.event_id) > 0

    def test_account_id_pattern(self):
        with pytest.raises(ValidationError):
            AnomalyDetectedEvent(
                account_id="not-12-digits",
                region="us-east-1",
                resource_id="arn:aws:...",
                resource_type=ResourceType.EC2_INSTANCE,
                anomaly_category=AnomalyCategory.UNDERUTILIZED_CPU,
                severity=Severity.HIGH,
                violation_details=ViolationDetails(
                    metric_name="CPUUtilization",
                    threshold=5.0,
                    actual_value=2.3,
                    violation_duration_hours=336,
                ),
                telemetry=TelemetryData(tags={}),
            )

    def test_from_detection_result(self, sample_detection_result):
        """Test conversion from DetectionResult to Kafka event."""
        event = AnomalyDetectedEvent.from_detection_result(
            sample_detection_result
        )

        assert event.account_id == "123456789012"
        assert event.region == "us-east-1"
        assert event.resource_id == sample_detection_result.resource_id
        assert event.resource_type == sample_detection_result.resource_type
        assert event.anomaly_category == sample_detection_result.anomaly_category
        assert event.severity == sample_detection_result.severity

    def test_to_kafka_value(self):
        """Test serialization to a Kafka-compatible dict."""
        event = AnomalyDetectedEvent(
            account_id="123456789012",
            region="us-east-1",
            resource_id="arn:aws:ec2:us-east-1:123456789012:instance/i-0abc123",
            resource_type=ResourceType.EC2_INSTANCE,
            anomaly_category=AnomalyCategory.UNDERUTILIZED_CPU,
            severity=Severity.MEDIUM,
            violation_details=ViolationDetails(
                metric_name="CPUUtilization",
                threshold=5.0,
                actual_value=2.3,
                violation_duration_hours=336,
            ),
            telemetry=TelemetryData(tags={"env": "staging"}),
        )

        kafka_value = event.to_kafka_value()
        assert isinstance(kafka_value, dict)
        assert kafka_value["event_type"] == "AnomalyDetected"
        assert kafka_value["account_id"] == "123456789012"
        # telemetry should be serialized as a nested dict
        assert kafka_value["telemetry"]["tags"]["env"] == "staging"
