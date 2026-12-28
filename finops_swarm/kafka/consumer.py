"""
Kafka consumer entry point for the Telemetry & Anomaly Agent.

The consumer listens for trigger events (e.g., scheduled scan requests
or CloudWatch alarm events) and executes the anomaly detection engine.

In production, this runs as a long-lived service within the Temporal
worker ecosystem, consuming from:
  - `telemetry.scan.trigger` — Scheduled scan cycle requests
  - `cloudwatch.alarms` — Real-time CloudWatch alarm events
"""

import asyncio
import json
import logging
from typing import Callable, Optional

from aiokafka import AIOKafkaConsumer

from finops_swarm.config import KafkaConfig, config as app_config
from finops_swarm.kafka.producer import AnomalyEventProducer
from finops_swarm.detection.engine import AnomalyDetectionEngine
from finops_swarm.models.schemas import AnomalyDetectedEvent, DetectionResult

logger = logging.getLogger(__name__)


class TelemetryAgentConsumer:
    """
    Kafka consumer that drives anomaly detection cycles.

    Designed as a reusable component:
      - Can run as a standalone process
      - Or be embedded in a Temporal activity
      - Respects Kafka consumer groups for horizontal scaling

    Usage:
        consumer = TelemetryAgentConsumer()
        await consumer.run_forever()  # blocks
    """

    def __init__(
        self,
        config: Optional[KafkaConfig] = None,
        detection_engine: Optional[AnomalyDetectionEngine] = None,
        event_producer: Optional[AnomalyEventProducer] = None,
    ):
        self.config = config or app_config.kafka
        self.engine = detection_engine or AnomalyDetectionEngine()
        self.producer = event_producer or AnomalyEventProducer()

        self._consumer: Optional[AIOKafkaConsumer] = None
        self._running = False

    async def run_once(self) -> list[DetectionResult]:
        """
        Execute a single scan cycle.

        This is the entry point for Temporal activity execution.

        Returns:
            List of DetectionResult from this scan cycle.
        """
        logger.info("Starting anomaly detection scan cycle")

        # Scan all resource types
        ec2_results = await self.engine.scan_ec2_instances()
        volume_results = await self.engine.scan_unattached_volumes()

        all_results = ec2_results + volume_results

        # Publish results to Kafka
        await self.producer.start()
        try:
            for result in all_results:
                event = AnomalyDetectedEvent.from_detection_result(result)
                await self.producer.publish(event)
        finally:
            await self.producer.stop()

        logger.info(
            f"Scan cycle complete: {len(all_results)} anomalies published"
        )
        return all_results

    async def run_forever(self) -> None:
        """
        Run the agent as a long-lived Kafka consumer.

        Listens for trigger events and executes scan cycles on demand.
        This method blocks indefinitely.
        """
        self._running = True

        await self.producer.start()
        try:
            self._consumer = AIOKafkaConsumer(
                "telemetry.scan.trigger",
                "cloudwatch.alarms",
                bootstrap_servers=self.config.bootstrap_servers,
                group_id=self.config.consumer_group_id,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            )
            await self._consumer.start()
            logger.info(
                f"Telemetry Agent consumer started (group={self.config.consumer_group_id})"
            )

            async for msg in self._consumer:
                try:
                    logger.debug(f"Received trigger: {msg.topic}[{msg.partition}]")

                    if msg.topic == "telemetry.scan.trigger":
                        results = await self.run_once()
                        logger.info(
                            f"Triggered scan produced {len(results)} anomalies"
                        )
                    elif msg.topic == "cloudwatch.alarms":
                        # Real-time alarm: evaluate a single resource
                        await self._handle_alarm_event(msg.value)
                    else:
                        logger.warning(f"Unknown topic: {msg.topic}")

                except Exception as e:
                    logger.error(
                        f"Error processing message from {msg.topic}: {e}",
                        exc_info=True,
                    )

        except asyncio.CancelledError:
            logger.info("Consumer cancelled, shutting down...")
        finally:
            if self._consumer:
                await self._consumer.stop()
            await self.producer.stop()
            self._running = False

    async def _handle_alarm_event(self, alarm_event: dict) -> None:
        """
        Handle a real-time CloudWatch alarm event.

        For now, this triggers a full scan. In production, this would
        extract the specific resource from the alarm payload and evaluate
        only that resource for efficiency.
        """
        logger.info(
            f"CloudWatch alarm received: {alarm_event.get('alarmName', 'unknown')}"
        )

        if alarm_event.get("alarmName", "").startswith("FinOps-"):
            # This is our own alarm — skip to avoid feedback loops
            logger.debug("Skipping FinOps-generated alarm")
            return

        # Trigger a full scan (could optimize to single-resource)
        results = await self.engine.scan_ec2_instances()
        for result in results:
            event = AnomalyDetectedEvent.from_detection_result(result)
            await self.producer.publish(event)

    @property
    def is_running(self) -> bool:
        return self._running

    async def shutdown(self) -> None:
        """Graceful shutdown."""
        logger.info("Shutting down Telemetry Agent consumer...")
        self._running = False
        if self._consumer:
            await self._consumer.stop()
        await self.producer.stop()


def cli() -> None:
    """Console script entrypoint for `finops-consumer`."""
    logging.basicConfig(level=logging.INFO)
    consumer = TelemetryAgentConsumer()
    asyncio.run(consumer.run_forever())


if __name__ == "__main__":
    cli()
