"""
Anomaly Detection Engine.

Orchestrates all detection rules across different resource types.
Coordinates CloudWatch metric fetching with rule evaluation to
produce DetectionResult objects that feed into the Kafka pipeline.

The engine is designed to:
  1. Process many resources in a single scan cycle
  2. Skip resources that fail safety pre-checks
  3. Enrich results with Compute Optimizer recommendations
  4. Return only actionable anomalies for downstream processing
"""

import logging
from datetime import datetime, timezone
from typing import Optional

from finops_swarm.config import AppConfig, config as app_config
from finops_swarm.clients.cloudwatch import CloudWatchClient
from finops_swarm.clients.compute_optimizer import ComputeOptimizerClient
from finops_swarm.models.schemas import (
    AnomalyCategory,
    ComputeOptimizerRecommendation,
    DetectionResult,
    MetricDataPoint,
    ResourceType,
    TelemetryData,
)
from finops_swarm.detection import rules

logger = logging.getLogger(__name__)


class AnomalyDetectionEngine:
    """
    Core engine that orchestrates anomaly detection scans.

    Usage:
        engine = AnomalyDetectionEngine()
        results = await engine.scan_ec2_instances()
        for result in results:
            # publish to Kafka
            ...
    """

    def __init__(
        self,
        config: Optional[AppConfig] = None,
        cloudwatch: Optional[CloudWatchClient] = None,
        compute_optimizer: Optional[ComputeOptimizerClient] = None,
    ):
        self.config = config or app_config
        self.cloudwatch = cloudwatch or CloudWatchClient(self.config.cloudwatch)
        self.compute_optimizer = compute_optimizer or ComputeOptimizerClient(
            self.config.compute_optimizer
        )

        # Statistics for observability
        self.stats = {
            "resources_scanned": 0,
            "anomalies_detected": 0,
            "resources_skipped": 0,
            "errors": 0,
        }

    # ═══════════════════════════════════════════════════════════
    #  Public API
    # ═══════════════════════════════════════════════════════════

    async def scan_ec2_instances(self) -> list[DetectionResult]:
        """
        Scan all running EC2 instances for CPU underutilization anomalies.

        Flow:
          1. List all running EC2 instances
          2. For each instance, fetch CPUUtilization metrics
          3. Run the underutilized CPU detection rule
          4. Enrich with Compute Optimizer recommendations
          5. Return only actionable DetectionResults

        Returns:
            A list of DetectionResult objects for anomalies found.
        """
        results: list[DetectionResult] = []
        instances = await self.cloudwatch.list_ec2_instances()

        for instance in instances:
            try:
                instance_id = instance["InstanceId"]
                instance_type = instance.get("InstanceType", "unknown")
                tags = self._parse_tags(instance.get("Tags", []))
                vpc_id = instance.get("VpcId", "")
                az = instance.get("Placement", {}).get("AvailabilityZone", "")

                self.stats["resources_scanned"] += 1

                # ── Pre-check: skip instances with protected tags ──
                if self._has_protected_tag(tags):
                    self.stats["resources_skipped"] += 1
                    logger.debug(f"Skipping protected instance {instance_id}")
                    continue

                # ── Fetch CPU metrics ──
                cpu_datapoints = await self.cloudwatch.get_ec2_cpu_utilization(
                    instance_id,
                    lookback_days=self.config.detection.cpu_violation_days,
                )

                if not cpu_datapoints:
                    logger.debug(f"No CPU data for {instance_id}, skipping")
                    continue

                # ── Build telemetry payload ──
                telemetry = TelemetryData(
                    tags=tags,
                    current_instance_type=instance_type,
                    current_monthly_cost=self._estimate_ec2_cost(instance_type),
                    auto_scaling_group_name=self._find_asg_tag(tags),
                    environment=tags.get("environment", tags.get("Environment")),
                    vpc_id=vpc_id,
                    availability_zone=az,
                    metric_datapoints=cpu_datapoints,
                )

                # ── Run CPU underutilization rule ──
                result = rules.check_underutilized_cpu(
                    resource_id=self._build_instance_arn(instance_id),
                    datapoints=cpu_datapoints,
                    telemetry=telemetry,
                    config=self.config.detection,
                )

                if result is None:
                    continue  # Not anomalous

                # ── Enrich with Compute Optimizer ──
                instance_arn = self._build_instance_arn(instance_id)
                co_rec = await self.compute_optimizer.get_ec2_recommendation(
                    instance_arn
                )
                if co_rec:
                    result = self._merge_co_recommendation(result, co_rec)

                results.append(result)
                self.stats["anomalies_detected"] += 1

                logger.info(
                    f"Anomaly detected: {instance_id} "
                    f"(CPU avg={result.violation_details.actual_value}%, "
                    f"severity={result.severity.value})"
                )

            except Exception as e:
                self.stats["errors"] += 1
                logger.error(
                    f"Error scanning instance {instance.get('InstanceId', 'unknown')}: {e}",
                    exc_info=True,
                )

        logger.info(
            f"Scan complete: {self.stats['resources_scanned']} scanned, "
            f"{self.stats['anomalies_detected']} anomalies, "
            f"{self.stats['resources_skipped']} skipped, "
            f"{self.stats['errors']} errors"
        )
        return results

    async def scan_unattached_volumes(self) -> list[DetectionResult]:
        """
        Scan for unattached EBS volumes that can be deleted/snapshotted.

        Returns:
            A list of DetectionResult objects for unattached volumes.
        """
        results: list[DetectionResult] = []
        volumes = await self.cloudwatch.list_unattached_volumes()

        for vol in volumes:
            try:
                volume_id = vol["VolumeId"]
                size_gb = vol.get("Size", 0)
                tags = self._parse_tags(vol.get("Tags", []))
                state = vol.get("Status", "available")
                az = vol.get("AvailabilityZone", "")

                self.stats["resources_scanned"] += 1

                telemetry = TelemetryData(
                    tags=tags,
                    current_monthly_cost=size_gb * 0.08,
                    availability_zone=az,
                )

                result = rules.check_unattached_ebs_volume(
                    resource_id=f"arn:aws:ec2:{self.config.cloudwatch.region}:{self._get_account_id()}:volume/{volume_id}",
                    volume_state=state,
                    telemetry=telemetry,
                    config=self.config.detection,
                    size_gb=size_gb,
                )

                if result:
                    results.append(result)
                    self.stats["anomalies_detected"] += 1

            except Exception as e:
                self.stats["errors"] += 1
                logger.error(
                    f"Error scanning volume {vol.get('VolumeId', 'unknown')}: {e}"
                )

        return results

    # ═══════════════════════════════════════════════════════════
    #  Helpers
    # ═══════════════════════════════════════════════════════════

    PROTECTED_TAG_KEYS = {
        "environment:production",
        "tier:critical",
        "sla:business-critical",
        "do-not-downsize:true",
    }

    @staticmethod
    def _parse_tags(tags: list[dict]) -> dict[str, str]:
        """Convert AWS Tag list [{Key, Value}] to dict."""
        return {t["Key"]: t["Value"] for t in tags if "Key" in t and "Value" in t}

    @staticmethod
    def _has_protected_tag(tags: dict[str, str]) -> bool:
        """Check if any protected tag key:value pair matches."""
        for tag_key, tag_value in tags.items():
            combined = f"{tag_key}:{tag_value}".lower()
            if combined in AnomalyDetectionEngine.PROTECTED_TAG_KEYS:
                return True
        return False

    @staticmethod
    def _find_asg_tag(tags: dict[str, str]) -> Optional[str]:
        """Find the Auto Scaling Group name from tags."""
        for key in ("aws:autoscaling:groupName", "asg", "autoscaling"):
            if key in tags:
                return tags[key]
        return None

    def _build_instance_arn(self, instance_id: str) -> str:
        """Build a standard EC2 instance ARN."""
        account_id = self._get_account_id()
        region = self.config.cloudwatch.region
        return f"arn:aws:ec2:{region}:{account_id}:instance/{instance_id}"

    def _get_account_id(self) -> str:
        """Get the current AWS account ID from STS or fallback."""
        import os
        # Allow override via environment for testing
        test_account = os.getenv("AWS_ACCOUNT_ID")
        if test_account:
            return test_account
        import boto3
        sts = boto3.client("sts", region_name=self.config.cloudwatch.region)
        return sts.get_caller_identity()["Account"]

    @staticmethod
    def _estimate_ec2_cost(instance_type: str, hours_per_month: int = 730) -> float:
        """
        Rough monthly cost estimate for an EC2 instance type.

        Uses a simplified mapping. In production, use AWS Price List API.
        """
        # Approximate on-demand costs per hour for common types (us-east-1)
        cost_map = {
            "t3.nano": 0.0052, "t3.micro": 0.0104, "t3.small": 0.0208,
            "t3.medium": 0.0416, "t3.large": 0.0832, "t3.xlarge": 0.1664,
            "t3.2xlarge": 0.3328,
            "m5.large": 0.096, "m5.xlarge": 0.192, "m5.2xlarge": 0.384,
            "m5.4xlarge": 0.768, "m5.8xlarge": 1.536,
            "c5.large": 0.085, "c5.xlarge": 0.17, "c5.2xlarge": 0.34,
            "c5.4xlarge": 0.68, "c5.9xlarge": 1.53,
            "r5.large": 0.126, "r5.xlarge": 0.252, "r5.2xlarge": 0.504,
            "r5.4xlarge": 1.008, "r5.8xlarge": 2.016,
        }
        hourly = cost_map.get(instance_type, 0.10)  # default $0.10/hr
        return round(hourly * hours_per_month, 2)

    @staticmethod
    def _merge_co_recommendation(
        result: DetectionResult,
        co_rec: ComputeOptimizerRecommendation,
    ) -> DetectionResult:
        """Enrich a DetectionResult with Compute Optimizer data."""
        # If CO says overprovisioned, keep the CPu anomaly. If not, override category.
        new_result = DetectionResult(
            resource_id=result.resource_id,
            resource_type=result.resource_type,
            anomaly_category=result.anomaly_category,
            severity=result.severity,
            violation_details=result.violation_details,
            telemetry=result.telemetry,
            compute_optimizer_rec=co_rec,
            detected_at=result.detected_at,
            is_actionable=result.is_actionable,
            skip_reason=result.skip_reason,
        )
        return new_result
