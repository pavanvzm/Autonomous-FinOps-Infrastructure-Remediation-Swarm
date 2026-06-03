"""
Tests for the AnomalyEventProducer (Kafka producer).
"""

import pytest
from unittest.mock import AsyncMock, MagicMock, patch

from finops_swarm.kafka.producer import AnomalyEventProducer
from finops_swarm.models.schemas import (
    AnomalyDetectedEvent,
    AnomalyCategory,
    ResourceType,
    Severity,
    TelemetryData,
    ViolationDetails,
)


@pytest.fixture
def sample_event() -> AnomalyDetectedEvent:
    """A sample AnomalyDetected event for testing."""
    return AnomalyDetectedEvent(
        account_id="123456789012",
        region="us-east-1",
        resource_id="arn:aws:ec2:us-east-1:123456789012:instance/i-test",
        resource_type=ResourceType.EC2_INSTANCE,
        anomaly_category=AnomalyCategory.UNDERUTILIZED_CPU,
        severity=Severity.MEDIUM,
        violation_details=ViolationDetails(
            metric_name="CPUUtilization",
            threshold=5.0,
            actual_value=2.3,
            violation_duration_hours=336,
        ),
        telemetry=TelemetryData(tags={"env": "test"}),
    )


class TestAnomalyEventProducer:
    """Tests for the AnomalyEventProducer."""

    @pytest.mark.asyncio
    async def test_start_stop(self):
        """Should start and stop the producer cleanly."""
        producer = AnomalyEventProducer()

        with patch.object(producer, "_producer", None):
            with patch("aiokafka.AIOKafkaProducer") as MockProducer:
                mock_instance = MagicMock()
                mock_instance.start = AsyncMock()
                mock_instance.stop = AsyncMock()
                MockProducer.return_value = mock_instance

                await producer.start()
                assert producer._producer is not None
                mock_instance.start.assert_called_once()

                await producer.stop()
                assert producer._producer is None
                mock_instance.stop.assert_called_once()

    @pytest.mark.asyncio
    async def test_publish_success(self, sample_event):
        """Should publish an event and return True."""
        producer = AnomalyEventProducer()

        mock_producer = MagicMock()
        mock_producer.send_and_wait = AsyncMock()
        producer._producer = mock_producer

        result = await producer.publish(sample_event)

        assert result is True
        mock_producer.send_and_wait.assert_called_once()

    @pytest.mark.asyncio
    async def test_publish_failure_sends_to_dlq(self, sample_event):
        """Should send to DLQ if primary publish fails."""
        producer = AnomalyEventProducer()

        mock_producer = MagicMock()
        # First send fails
        mock_producer.send_and_wait = AsyncMock(side_effect=[
            Exception("Kafka broker unreachable"),
            None,  # DLQ succeeds
        ])
        producer._producer = mock_producer

        result = await producer.publish(sample_event)

        assert result is False
        # Should have called send_and_wait twice (main + DLQ)
        assert mock_producer.send_and_wait.call_count == 2

    @pytest.mark.asyncio
    async def test_publish_without_start_raises(self, sample_event):
        """Should raise if publish called before start."""
        producer = AnomalyEventProducer()
        producer._producer = None

        with pytest.raises(RuntimeError, match="Producer not started"):
            await producer.publish(sample_event)

    @pytest.mark.asyncio
    async def test_uses_resource_id_as_key(self, sample_event):
        """Should use resource_id as the Kafka message key."""
        producer = AnomalyEventProducer()

        mock_producer = MagicMock()
        mock_producer.send_and_wait = AsyncMock()
        producer._producer = mock_producer

        await producer.publish(sample_event)

        call_kwargs = mock_producer.send_and_wait.call_args[1]
        assert call_kwargs["key"] == sample_event.resource_id

    @pytest.mark.asyncio
    async def test_custom_topic(self, sample_event):
        """Should allow overriding the target topic."""
        producer = AnomalyEventProducer()

        mock_producer = MagicMock()
        mock_producer.send_and_wait = AsyncMock()
        producer._producer = mock_producer

        await producer.publish(sample_event, topic="custom.topic")

        call_kwargs = mock_producer.send_and_wait.call_args[1]
        assert call_kwargs["topic"] == "custom.topic"
