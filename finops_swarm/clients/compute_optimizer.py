"""
AWS Compute Optimizer client wrapper.

Fetches right-sizing recommendations from AWS Compute Optimizer
for EC2 instances, Auto Scaling Groups, and RDS instances.

Compute Optimizer provides machine learning-powered recommendations
that detect over-provisioned and under-provisioned resources based
on historical utilization metrics.
"""

import logging
from typing import Optional

import boto3

from finops_swarm.config import ComputeOptimizerConfig
from finops_swarm.models.schemas import (
    ComputeOptimizerRecommendation,
    Finding,
)

logger = logging.getLogger(__name__)


class ComputeOptimizerClient:
    """
    Wrapper around the AWS Compute Optimizer API.

    Provides methods to retrieve optimization recommendations
    for EC2 instances, enabling the Telemetry Agent to correlate
    CloudWatch metrics with ML-powered recommendations.
    """

    def __init__(self, config: Optional[ComputeOptimizerConfig] = None):
        self.config = config or ComputeOptimizerConfig()
        self._client = boto3.client(
            "compute-optimizer",
            region_name="us-east-1",  # CO is a global service but requires a region
        )

    async def get_ec2_recommendation(
        self, instance_arn: str
    ) -> Optional[ComputeOptimizerRecommendation]:
        """
        Get the Compute Optimizer recommendation for a single EC2 instance.

        Args:
            instance_arn: The full ARN of the EC2 instance.

        Returns:
            A ComputeOptimizerRecommendation if one exists, otherwise None.
        """
        if not self.config.enabled:
            return None

        try:
            response = self._client.get_ec2_instance_recommendations(
                InstanceArns=[instance_arn],
                MaxResults=1,
            )

            recommendations = response.get("instanceRecommendations", [])
            if not recommendations:
                return None

            rec = recommendations[0]
            finding = Finding(rec.get("Finding", "NotOptimized"))

            # Get the top recommendation option
            options = rec.get("recommendationOptions", [])
            recommended_type = None
            performance_risk = 0.0
            reason_codes = rec.get("findingReasonCodes", [])

            if options:
                recommended_type = options[0].get("instanceType")
                performance_risk = options[0].get(
                    "performanceRisk", 0.0
                )

            return ComputeOptimizerRecommendation(
                finding=finding,
                current_instance_type=rec.get("currentInstanceType", ""),
                recommended_instance_type=recommended_type,
                reason_codes=reason_codes,
                performance_risk=performance_risk,
            )

        except Exception as e:
            logger.warning(
                f"Compute Optimizer lookup failed for {instance_arn}: {e}"
            )
            return None

    async def get_bulk_recommendations(
        self, instance_arns: list[str]
    ) -> dict[str, ComputeOptimizerRecommendation]:
        """
        Fetch recommendations for multiple instances in bulk.

        Args:
            instance_arns: List of EC2 instance ARNs.

        Returns:
            A dict mapping instance ARN → ComputeOptimizerRecommendation.
        """
        if not self.config.enabled or not instance_arns:
            return {}

        results: dict[str, ComputeOptimizerRecommendation] = {}

        # Process in batches of 50 (API limit)
        batch_size = 50
        for i in range(0, len(instance_arns), batch_size):
            batch = instance_arns[i : i + batch_size]
            try:
                response = self._client.get_ec2_instance_recommendations(
                    InstanceArns=batch,
                    MaxResults=batch_size,
                )
                for rec in response.get("instanceRecommendations", []):
                    arn = rec.get("instanceArn", "")
                    if not arn:
                        continue

                    finding = Finding(rec.get("Finding", "NotOptimized"))
                    options = rec.get("recommendationOptions", [])
                    recommended_type = options[0].get("instanceType") if options else None
                    performance_risk = options[0].get("performanceRisk", 0.0) if options else 0.0

                    results[arn] = ComputeOptimizerRecommendation(
                        finding=finding,
                        current_instance_type=rec.get("currentInstanceType", ""),
                        recommended_instance_type=recommended_type,
                        reason_codes=rec.get("findingReasonCodes", []),
                        performance_risk=performance_risk,
                    )

            except Exception as e:
                logger.warning(f"Compute Optimizer bulk lookup failed for batch {i}: {e}")

        logger.info(
            f"Fetched {len(results)} Compute Optimizer recommendations "
            f"out of {len(instance_arns)} instances"
        )
        return results
