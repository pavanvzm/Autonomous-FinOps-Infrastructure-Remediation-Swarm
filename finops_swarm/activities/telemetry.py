"""
Temporal activity definitions for the Telemetry & Anomaly Agent.

These activities are registered with the Temporal worker and called
by the RemediationOrchestrator workflow.
"""

import logging
from typing import Optional

from temporalio import activity

from finops_swarm.detection.engine import AnomalyDetectionEngine
from finops_swarm.kafka.producer import AnomalyEventProducer
from finops_swarm.models.schemas import AnomalyDetectedEvent, DetectionResult

logger = logging.getLogger(__name__)


@activity.defn
async def analyze_telemetry_activity(anomaly_event: dict) -> dict:
    """
    Temporal activity: Analyze telemetry for a given anomaly event.

    This activity is called by the RemediationOrchestrator workflow
    to enrich raw anomaly data with detailed metrics.

    Args:
        anomaly_event: The original AnomalyDetected event from Kafka.

    Returns:
        Enriched telemetry data dictionary for downstream activities.
    """
    activity.logger.info(f"Analyzing telemetry for {anomaly_event.get('resourceId', 'unknown')}")

    # Extract key fields
    resource_id = anomaly_event.get("resourceId", "")
    resource_type = anomaly_event.get("resourceType", "")

    # In a full implementation, this would:
    # 1. Fetch additional CloudWatch metrics for the specific resource
    # 2. Correlate with related resources (e.g., attached EBS volumes)
    # 3. Enrich with cost data from AWS Cost Explorer
    # 4. Return a comprehensive telemetry snapshot

    return {
        "resource_id": resource_id,
        "resource_type": resource_type,
        "analyzed_at": __import__("datetime").datetime.utcnow().isoformat() + "Z",
        "additional_metrics_fetched": False,  # Placeholder
        "correlated_resources": [],
    }


@activity.defn
async def full_scan_activity() -> list[dict]:
    """
    Temporal activity: Execute a full anomaly detection scan cycle.

    This activity lists all resources, fetches metrics, runs detection
    rules, and publishes AnomalyDetected events to Kafka.

    Can be triggered on a schedule (e.g., every 6 hours) or on-demand.

    Returns:
        List of serialized DetectionResult dicts.
    """
    activity.logger.info("Starting full anomaly detection scan")

    engine = AnomalyDetectionEngine()
    producer = AnomalyEventProducer()
    await producer.start()

    try:
        ec2_results = await engine.scan_ec2_instances()
        volume_results = await engine.scan_unattached_volumes()
        all_results = ec2_results + volume_results

        published_count = 0
        for result in all_results:
            event = AnomalyDetectedEvent.from_detection_result(result)
            success = await producer.publish(event)
            if success:
                published_count += 1

        activity.logger.info(
            f"Full scan complete: {len(all_results)} anomalies, "
            f"{published_count} published"
        )

        # Return serializable dicts for Temporal
        return [
            result.model_dump(mode="json") for result in all_results
        ]

    finally:
        await producer.stop()
