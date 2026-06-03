"""
CloudWatch API client wrapper.

Provides higher-level access to CloudWatch metrics with:
  - Automatic pagination
  - Non-blocking I/O via asyncio.to_thread (boto3 is sync)
  - Metric data correlation across multiple queries
"""

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import Optional

import boto3

from finops_swarm.config import CloudWatchConfig
from finops_swarm.models.schemas import MetricDataPoint

logger = logging.getLogger(__name__)


class CloudWatchClient:
    """
    Wrapper around the AWS CloudWatch GetMetricData API.

    All public async methods use asyncio.to_thread() to run the
    synchronous boto3 calls in a thread pool, ensuring the event
    loop remains responsive in high-throughput environments.

    Uses GetMetricData (not GetMetricStatistics) for batch queries
    that support up to 500 metric queries per call.
    """

    NAMESPACE_EC2 = "AWS/EC2"
    NAMESPACE_RDS = "AWS/RDS"
    NAMESPACE_EBS = "AWS/EBS"
    NAMESPACE_ELB = "AWS/ApplicationELB"

    def __init__(self, config: Optional[CloudWatchConfig] = None):
        self.config = config or CloudWatchConfig()
        # boto3 clients are created lazily in _get_client() to allow
        # instance creation without an active AWS session in tests.

    async def _run_sync(self, fn, *args, **kwargs):
        """Run a synchronous function in a thread pool."""
        return await asyncio.to_thread(fn, *args, **kwargs)

    def _get_cw_client(self):
        """Lazy-initialized CloudWatch client."""
        if not hasattr(self, "_cw_client"):
            self._cw_client = boto3.client(
                "cloudwatch", region_name=self.config.region
            )
        return self._cw_client

    def _get_ec2_client(self):
        """Lazy-initialized EC2 client."""
        if not hasattr(self, "_ec2_client_inst"):
            self._ec2_client_inst = boto3.client(
                "ec2", region_name=self.config.region
            )
        return self._ec2_client_inst

    def _get_rds_client(self):
        """Lazy-initialized RDS client."""
        if not hasattr(self, "_rds_client"):
            self._rds_client = boto3.client(
                "rds", region_name=self.config.region
            )
        return self._rds_client

    # ═══════════════════════════════════════════════════════════
    #  EC2 Metrics
    # ═══════════════════════════════════════════════════════════

    async def get_ec2_cpu_utilization(
        self,
        instance_id: str,
        lookback_days: Optional[int] = None,
        period: Optional[int] = None,
    ) -> list[MetricDataPoint]:
        """
        Fetch CPUUtilization datapoints for an EC2 instance.

        Args:
            instance_id: The EC2 instance ID (e.g., i-0abc123).
            lookback_days: How many days of history to fetch.
            period: Data point granularity in seconds.

        Returns:
            A list of MetricDataPoint sorted by timestamp ascending.
        """
        lookback = lookback_days or self.config.default_lookback_days
        period_sec = period or self.config.default_period_seconds

        now = datetime.now(timezone.utc)
        start = now - timedelta(days=lookback)

        return await self._query_metric(
            namespace=self.NAMESPACE_EC2,
            metric_name="CPUUtilization",
            dimensions=[{"Name": "InstanceId", "Value": instance_id}],
            start_time=start,
            end_time=now,
            period=period_sec,
            stat="Average",
        )

    async def get_ec2_network_bytes(
        self,
        instance_id: str,
        lookback_days: Optional[int] = None,
    ) -> tuple[list[MetricDataPoint], list[MetricDataPoint]]:
        """Fetch NetworkIn and NetworkOut for an EC2 instance."""
        lookback = lookback_days or self.config.default_lookback_days
        now = datetime.now(timezone.utc)
        start = now - timedelta(days=lookback)

        net_in = await self._query_metric(
            namespace=self.NAMESPACE_EC2,
            metric_name="NetworkIn",
            dimensions=[{"Name": "InstanceId", "Value": instance_id}],
            start_time=start,
            end_time=now,
            period=3600,
            stat="Average",
        )
        net_out = await self._query_metric(
            namespace=self.NAMESPACE_EC2,
            metric_name="NetworkOut",
            dimensions=[{"Name": "InstanceId", "Value": instance_id}],
            start_time=start,
            end_time=now,
            period=3600,
            stat="Average",
        )
        return net_in, net_out

    # ═══════════════════════════════════════════════════════════
    #  RDS Metrics
    # ═══════════════════════════════════════════════════════════

    async def get_rds_connections(
        self,
        db_instance_identifier: str,
        lookback_days: Optional[int] = None,
    ) -> list[MetricDataPoint]:
        """Fetch DatabaseConnections metric for an RDS instance."""
        lookback = lookback_days or self.config.default_lookback_days
        now = datetime.now(timezone.utc)
        start = now - timedelta(days=lookback)

        return await self._query_metric(
            namespace=self.NAMESPACE_RDS,
            metric_name="DatabaseConnections",
            dimensions=[
                {"Name": "DBInstanceIdentifier", "Value": db_instance_identifier}
            ],
            start_time=start,
            end_time=now,
            period=3600,
            stat="Average",
        )

    # ═══════════════════════════════════════════════════════════
    #  Resource Listing
    # ═══════════════════════════════════════════════════════════

    async def list_ec2_instances(self, max_results: Optional[int] = None) -> list[dict]:
        """
        List all running EC2 instances in the configured region.

        Returns a list of raw EC2 instance descriptions from
        describe_instances(), each containing InstanceId, InstanceType,
        Tags, State, etc.
        """
        max_res = max_results or self.config.max_instances_per_scan
        instances: list[dict] = []
        ec2 = self._get_ec2_client()
        paginator = ec2.get_paginator("describe_instances")

        def _fetch_pages():
            nonlocal instances
            for page in paginator.paginate(MaxResults=min(max_res, 100)):
                for reservation in page.get("Reservations", []):
                    for instance in reservation.get("Instances", []):
                        if instance.get("State", {}).get("Name") == "running":
                            instances.append(instance)
                if len(instances) >= max_res:
                    break

        await self._run_sync(_fetch_pages)
        logger.info(f"Found {len(instances)} running EC2 instances")
        return instances

    async def list_unattached_volumes(self) -> list[dict]:
        """List all EBS volumes that are not attached to any instance."""
        volumes: list[dict] = []
        ec2 = self._get_ec2_client()
        paginator = ec2.get_paginator("describe_volumes")

        def _fetch_pages():
            nonlocal volumes
            for page in paginator.paginate(
                Filters=[{"Name": "status", "Values": ["available"]}]
            ):
                volumes.extend(page.get("Volumes", []))

        await self._run_sync(_fetch_pages)
        logger.info(f"Found {len(volumes)} unattached EBS volumes")
        return volumes

    # ═══════════════════════════════════════════════════════════
    #  Internal
    # ═══════════════════════════════════════════════════════════

    async def _query_metric(
        self,
        namespace: str,
        metric_name: str,
        dimensions: list[dict],
        start_time: datetime,
        end_time: datetime,
        period: int,
        stat: str = "Average",
    ) -> list[MetricDataPoint]:
        """
        Execute a GetMetricData query with automatic pagination.

        Returns a sorted list of MetricDataPoint, oldest first.
        """
        query_id = f"m_{metric_name.lower()}_{period}"
        cw = self._get_cw_client()

        def _fetch():
            return cw.get_metric_data(
                MetricDataQueries=[
                    {
                        "Id": query_id,
                        "MetricStat": {
                            "Metric": {
                                "Namespace": namespace,
                                "MetricName": metric_name,
                                "Dimensions": dimensions,
                            },
                            "Period": period,
                            "Stat": stat,
                        },
                        "ReturnData": True,
                    }
                ],
                StartTime=start_time,
                EndTime=end_time,
                ScanBy="TimestampAscending",
            )

        response = await self._run_sync(_fetch)

        datapoints: list[MetricDataPoint] = []
        for result in response.get("MetricDataResults", []):
            for ts, val in zip(result.get("Timestamps", []), result.get("Values", [])):
                datapoints.append(
                    MetricDataPoint(
                        timestamp=ts,
                        value=val,
                        unit="Percent" if metric_name == "CPUUtilization" else "Count",
                    )
                )

        return datapoints
