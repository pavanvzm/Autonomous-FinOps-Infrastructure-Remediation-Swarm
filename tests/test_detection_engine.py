"""
Tests for the AnomalyDetectionEngine.
"""

from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest

from finops_swarm.detection.engine import AnomalyDetectionEngine
from finops_swarm.models.schemas import (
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


class TestAnomalyDetectionEngine:
    """Tests for the core detection engine."""

    @pytest.mark.asyncio
    async def test_scan_ec2_instances_detects_anomalies(
        self, app_config, low_cpu_datapoints
    ):
        """Should detect CPU underutilization anomalies."""
        engine = AnomalyDetectionEngine(config=app_config)

        # Mock CloudWatch to return sample instances with low CPU
        engine.cloudwatch.list_ec2_instances = AsyncMock(
            return_value=[
                {
                    "InstanceId": "i-0abc123",
                    "InstanceType": "m5.xlarge",
                    "Tags": [{"Key": "environment", "Value": "staging"}],
                    "VpcId": "vpc-123",
                    "Placement": {"AvailabilityZone": "us-east-1a"},
                    "State": {"Name": "running"},
                },
                {
                    "InstanceId": "i-0def456",
                    "InstanceType": "t3.medium",
                    "Tags": [{"Key": "Name", "Value": "web-02"}],
                    "VpcId": "vpc-123",
                    "Placement": {"AvailabilityZone": "us-east-1b"},
                    "State": {"Name": "running"},
                },
            ]
        )
        engine.cloudwatch.get_ec2_cpu_utilization = AsyncMock(
            return_value=low_cpu_datapoints
        )
        engine.compute_optimizer.get_ec2_recommendation = AsyncMock(
            return_value=None  # CO disabled in test config
        )

        # Mock _get_account_id to avoid real STS calls
        engine._get_account_id = MagicMock(return_value="123456789012")

        results = await engine.scan_ec2_instances()

        assert len(results) == 2  # Both instances underutilized
        for result in results:
            assert result.resource_type == ResourceType.EC2_INSTANCE
            assert result.anomaly_category == AnomalyCategory.UNDERUTILIZED_CPU
            assert result.is_actionable is True

    @pytest.mark.asyncio
    async def test_scan_skips_protected_instances(
        self, app_config, low_cpu_datapoints
    ):
        """Should skip instances with protected tags."""
        engine = AnomalyDetectionEngine(config=app_config)

        # Instance tagged as production-critical
        engine.cloudwatch.list_ec2_instances = AsyncMock(
            return_value=[
                {
                    "InstanceId": "i-prod-01",
                    "InstanceType": "r5.4xlarge",
                    "Tags": [
                        {"Key": "environment", "Value": "production"},
                        {"Key": "tier", "Value": "critical"},
                    ],
                    "VpcId": "vpc-123",
                    "Placement": {"AvailabilityZone": "us-east-1a"},
                    "State": {"Name": "running"},
                },
            ]
        )
        engine.cloudwatch.get_ec2_cpu_utilization = AsyncMock(
            return_value=low_cpu_datapoints
        )

        results = await engine.scan_ec2_instances()

        assert len(results) == 0  # Should be skipped
        assert engine.stats["resources_skipped"] == 1

    @pytest.mark.asyncio
    async def test_scan_enriches_with_compute_optimizer(
        self, app_config, low_cpu_datapoints
    ):
        """Should enrich results with Compute Optimizer data."""
        # Enable CO in config (patch the engine instance)
        engine = AnomalyDetectionEngine(config=app_config)
        engine.compute_optimizer.get_ec2_recommendation = AsyncMock(
            return_value=ComputeOptimizerRecommendation(
                finding=Finding.OVERPROVISIONED,
                current_instance_type="m5.xlarge",
                recommended_instance_type="m5.large",
                reason_codes=["CPUOverprovisioned"],
                performance_risk=0.1,
            )
        )
        engine.cloudwatch.list_ec2_instances = AsyncMock(
            return_value=[
                {
                    "InstanceId": "i-0abc123",
                    "InstanceType": "m5.xlarge",
                    "Tags": [],
                    "VpcId": "vpc-123",
                    "Placement": {"AvailabilityZone": "us-east-1a"},
                    "State": {"Name": "running"},
                },
            ]
        )
        engine.cloudwatch.get_ec2_cpu_utilization = AsyncMock(
            return_value=low_cpu_datapoints
        )

        # Mock _get_account_id to avoid real STS calls
        engine._get_account_id = MagicMock(return_value="123456789012")

        results = await engine.scan_ec2_instances()

        assert len(results) == 1
        assert results[0].compute_optimizer_rec is not None
        assert results[0].compute_optimizer_rec.finding == Finding.OVERPROVISIONED
        assert results[0].compute_optimizer_rec.recommended_instance_type == "m5.large"

    @pytest.mark.asyncio
    async def test_scan_error_handling(self, app_config):
        """Should handle errors gracefully without crashing."""
        engine = AnomalyDetectionEngine(config=app_config)

        # First instance throws, second is fine
        engine.cloudwatch.list_ec2_instances = AsyncMock(
            return_value=[
                {"InstanceId": "i-error", "InstanceType": "t3.medium", "Tags": [], "State": {"Name": "running"}},
                {"InstanceId": "i-good", "InstanceType": "t3.medium", "Tags": [], "State": {"Name": "running"}},
            ]
        )
        # First call raises, second returns no data (healthy)
        engine.cloudwatch.get_ec2_cpu_utilization = AsyncMock(
            side_effect=[
                Exception("CloudWatch API error"),
                [],  # No datapoints → no anomaly
            ]
        )

        results = await engine.scan_ec2_instances()

        assert len(results) == 0  # Error skipped, healthy skipped
        assert engine.stats["errors"] == 1
        assert engine.stats["resources_scanned"] == 2

    @pytest.mark.asyncio
    async def test_parse_tags(self):
        """Should convert AWS tag format to dict."""
        aws_tags = [
            {"Key": "Name", "Value": "web-01"},
            {"Key": "environment", "Value": "prod"},
        ]
        result = AnomalyDetectionEngine._parse_tags(aws_tags)
        assert result == {"Name": "web-01", "environment": "prod"}

    def test_estimate_ec2_cost(self):
        """Should estimate monthly cost for known instance types."""
        cost = AnomalyDetectionEngine._estimate_ec2_cost("m5.xlarge")
        assert cost == 140.16  # 0.192 * 730

        cost = AnomalyDetectionEngine._estimate_ec2_cost("unknown-type")
        assert cost == 73.0  # default $0.10 * 730

    def test_has_protected_tag(self):
        """Should detect protected tag combinations."""
        assert AnomalyDetectionEngine._has_protected_tag(
            {"environment": "production"}
        )
        assert not AnomalyDetectionEngine._has_protected_tag(
            {"environment": "staging"}
        )
        assert AnomalyDetectionEngine._has_protected_tag(
            {"do-not-downsize": "true"}
        )
