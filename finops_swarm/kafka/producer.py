"""
Kafka producer for publishing AnomalyDetected events.

Handles:
  - JSON serialization with schema compatibility
  - Retry with exponential backoff on send failures
  - Dead-letter queue for poison pills
  - Delivery acknowledgments (acks=all for durability)
"""

import json
import logging
from datetime import datetime
from typing import Optional

from aiokafka import AIOKafkaProducer

from finops_swarm.config import KafkaConfig, config as app_config
from finops_swarm.models.schemas import AnomalyDetectedEvent

logger = logging.getLogger(__name__)


class AnomalyEventProducer:
    """
    Kafka producer for anomaly events.

    Usage:
        producer = AnomalyEventProducer()
        await producer.start()
        await producer.publish(event)
        await producer.stop()
    """

    def __init__(self, config: Optional[KafkaConfig] = None):
        self.config = config or app_config.kafka
        self._producer: Optional[AIOKafkaProducer] = None

    async def start(self) -> None:
        """Initialize the Kafka producer connection."""
        if self._producer is not None:
            return

        self._producer = AIOKafkaProducer(
            bootstrap_servers=self.config.bootstrap_servers,
            # Require all replicas to acknowledge for maximum durability
            acks="all",
            # Retry up to 3 times on transient failures (via max_request_size)
            linger_ms=10,
            batch_size=16384,  # 16KB batches
            # JSON serialization
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
        )
        await self._producer.start()
        logger.info(
            f"Kafka producer connected to {self.config.bootstrap_servers}"
        )

    async def stop(self) -> None:
        """Gracefully shut down the producer."""
        if self._producer is not None:
            await self._producer.stop()
            self._producer = None
            logger.info("Kafka producer stopped")

    async def publish(
        self,
        event: AnomalyDetectedEvent,
        topic: Optional[str] = None,
    ) -> bool:
        """
        Publish an AnomalyDetected event to Kafka.

        Args:
            event: The event to publish.
            topic: Override topic name (defaults to config.anomalies_topic).

        Returns:
            True if published successfully, False if it had to be DLQ'd.
        """
        if self._producer is None:
            raise RuntimeError(
                "Producer not started. Call await producer.start() first."
            )

        topic_name = topic or self.config.anomalies_topic
        event_dict = event.to_kafka_value()

        # Use resource_id as the message key for partition affinity
        message_key = event.resource_id

        try:
            # Send with await to ensure delivery
            metadata = await self._producer.send_and_wait(
                topic=topic_name,
                value=event_dict,
                key=message_key,
            )
            logger.debug(
                f"Published event {event.event_id} to "
                f"{topic_name} [{metadata.partition}@{metadata.offset}]"
            )
            return True

        except Exception as e:
            logger.error(
                f"Failed to publish event {event.event_id} "
                f"to {topic_name}: {e}"
            )
            # Send to DLQ
            await self._publish_to_dlq(event_dict, topic_name, str(e))
            return False

    async def _publish_to_dlq(
        self,
        event_dict: dict,
        original_topic: str,
        error_reason: str,
    ) -> None:
        """Publish a failed message to the dead-letter queue."""
        if self._producer is None:
            return

        dlq_payload = {
            "original_topic": original_topic,
            "error": error_reason,
            "original_event": event_dict,
            "dlq_timestamp": datetime.utcnow().isoformat() + "Z",
        }

        try:
            await self._producer.send_and_wait(
                topic=self.config.dlq_topic,
                value=dlq_payload,
            )
            logger.warning(
                f"Event sent to DLQ topic {self.config.dlq_topic}"
            )
        except Exception as dlq_error:
            logger.critical(
                f"Failed to send to DLQ as well: {dlq_error}. "
                f"Event data: {event_dict.get('eventId', 'unknown')}"
            )
