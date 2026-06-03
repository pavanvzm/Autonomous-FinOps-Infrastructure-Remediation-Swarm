"""
Shared pytest fixtures for the Telemetry & Anomaly Agent tests.
"""

from datetime import datetime, timedelta, timezone
from typing import Any
from unittest.mock import MagicMock, AsyncMock

import pytest

from finops_swarm.config import AppConfig, CloudWatchConfig, DetectionConfig, KafkaConfig, ComputeOptimizerConfig
from finops_swarm.models.schemas import (
    AnomalyDetectedEvent,
    AnomalyCategory,
    DetectionResult,
    MetricDataPoint,
    ResourceType,
    Severity,
    TelemetryData,
    ViolationDetails,
    ComputeOptimizerRecommendation,
    Finding,
)


# ═══════════════════════════════════════════════════════════════
#  Fixture: Config
# ═══════════════════════════════════════════════════════════════


@pytest.fixture
def app_config() -> AppConfig:
    """Default application configuration for tests."""
    return AppConfig(
        cloudwatch=CloudWatchConfig(
            default_lookback_days=14,
            default_period_seconds=300,
            region="us-east-1",
            max_instances_per_scan=100,
        ),
        detection=DetectionConfig(
            cpu_underutilized_threshold=5.0,
            cpu_violation_days=14,
            cpu_recent_peak_max=50.0,
            ebs_unattached_statuses=("available",),
            rds_idle_connections_threshold=5,
            rds_idle_lookback_days=7,
        ),
        kafka=KafkaConfig(
            bootstrap_servers="localhost:9092",
            anomalies_topic="anomalies.detected.test",
            dlq_topic="anomalies.detected.dlq.test",
            consumer_group_id="finops-test",
        ),
        compute_optimizer=ComputeOptimizerConfig(enabled=False),
        environment="test",
        log_level="DEBUG",
    )


# ═══════════════════════════════════════════════════════════════
#  Fixture: Sample Data
# ═══════════════════════════════════════════════════════════════


@pytest.fixture
def low_cpu_datapoints() -> list[MetricDataPoint]:
    """14 days of low CPU datapoints (~2% average), sampled hourly."""
    now = datetime.now(timezone.utc)
    points = []
    for i in range(14 * 24):  # Every hour for 14 days -> 336 points
        ts = now - timedelta(days=14) + timedelta(hours=i)
        value = 0.5 + ((i * 7) % 40) / 10.0  # ~0.5% to 4.5%
        points.append(MetricDataPoint(timestamp=ts, value=value, unit="Percent"))
    return points


@pytest.fixture
def high_cpu_datapoints() -> list[MetricDataPoint]:
    """14 days of high CPU datapoints (~60% average), sampled hourly."""
    now = datetime.now(timezone.utc)
    points = []
    for i in range(14 * 24):  # Every hour for 14 days -> 336 points
        ts = now - timedelta(days=14) + timedelta(hours=i)
        value = 40.0 + ((i * 13) % 50) / 10.0  # 40% - 89%
        points.append(MetricDataPoint(timestamp=ts, value=value, unit="Percent"))
    return points


@pytest.fixture
def recent_burst_datapoints() -> list[MetricDataPoint]:
    """Low CPU overall but recent burst in last 24h (>50%)."""
    now = datetime.now(timezone.utc)
    points = []
    for i in range(14 * 24):  # Hourly for 14 days -> 336 points
        ts = now - timedelta(days=14) + timedelta(hours=i)
        if ts >= now - timedelta(hours=2):
            value = 75.0 + ((i * 3) % 20)  # Recent spike 75-95%
        else:
            value = 1.0 + ((i * 7) % 30) / 10.0  # Low otherwise ~1-4%
        points.append(MetricDataPoint(timestamp=ts, value=value, unit="Percent"))
    return points


@pytest.fixture
def sample_telemetry_ec2() -> TelemetryData:
    """Sample telemetry for an EC2 instance."""
    return TelemetryData(
        tags={"environment": "staging", "Name": "web-server-01"},
        current_instance_type="m5.xlarge",
        current_monthly_cost=140.16,
        vpc_id="vpc-12345",
        availability_zone="us-east-1a",
    )


@pytest.fixture
def sample_detection_result() -> DetectionResult:
    """A sample detection result for an underutilized EC2 instance."""
    return DetectionResult(
        resource_id="arn:aws:ec2:us-east-1:123456789012:instance/i-0abc123def456",
        resource_type=ResourceType.EC2_INSTANCE,
        anomaly_category=AnomalyCategory.UNDERUTILIZED_CPU,
        severity=Severity.HIGH,
        violation_details=ViolationDetails(
            metric_name="CPUUtilization",
            threshold=5.0,
            actual_value=2.3,
            violation_duration_hours=336,  # 14 days
            peak_usage_last_week=15.0,
        ),
        telemetry=TelemetryData(
            tags={"environment": "staging"},
            current_instance_type="m5.xlarge",
            current_monthly_cost=140.16,
        ),
        detected_at=datetime.now(timezone.utc),
        is_actionable=True,
    )


# ═══════════════════════════════════════════════════════════════
#  Fixture: Mocked Clients
# ═══════════════════════════════════════════════════════════════


@pytest.fixture
def mock_cloudwatch(mocker) -> MagicMock:
    """A fully mocked CloudWatchClient."""
    from finops_swarm.clients.cloudwatch import CloudWatchClient

    mock = mocker.patch(
        "finops_swarm.clients.cloudwatch.CloudWatchClient",
        autospec=True,
    )
    instance = mock.return_value

    # Make async methods return MagicMock / AsyncMock
    instance.get_ec2_cpu_utilization = AsyncMock()
    instance.get_rds_connections = AsyncMock()
    instance.list_ec2_instances = AsyncMock()
    instance.list_unattached_volumes = AsyncMock()

    return instance


@pytest.fixture
def mock_compute_optimizer(mocker) -> MagicMock:
    """A fully mocked ComputeOptimizerClient."""
    from finops_swarm.clients.compute_optimizer import ComputeOptimizerClient

    mock = mocker.patch(
        "finops_swarm.clients.compute_optimizer.ComputeOptimizerClient",
        autospec=True,
    )
    instance = mock.return_value
    instance.get_ec2_recommendation = AsyncMock()
    instance.get_bulk_recommendations = AsyncMock()
    return instance


@pytest.fixture
def mock_kafka_producer(mocker) -> MagicMock:
    """A fully mocked AnomalyEventProducer."""
    from finops_swarm.kafka.producer import AnomalyEventProducer

    mock = mocker.patch(
        "finops_swarm.kafka.producer.AnomalyEventProducer",
        autospec=True,
    )
    instance = mock.return_value
    instance.start = AsyncMock()
    instance.stop = AsyncMock()
    instance.publish = AsyncMock(return_value=True)
    return instance
