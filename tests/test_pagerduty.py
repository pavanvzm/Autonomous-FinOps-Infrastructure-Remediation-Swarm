"""
Tests for the PagerDuty Events API v2 client.
"""

from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest

from finops_swarm.clients.pagerduty import PagerDutyClient


class TestPagerDutyClient:
    """Tests for the PagerDutyEvents API v2 client."""

    def test_skips_when_not_configured(self):
        """Should return skipped status when no routing key."""
        client = PagerDutyClient(routing_key="")
        result = client.trigger_incident(
            summary="Test alert",
            source="test",
            severity="critical",
        )
        # This is a coroutine, so we need to await it
        import asyncio
        result = asyncio.run(result)
        assert result["status"] == "skipped"

    @pytest.mark.asyncio
    async def test_triggers_incident_successfully(self):
        """Should POST to PD Events API and return the response."""
        client = PagerDutyClient(routing_key="pd-key-123")

        with patch("httpx.AsyncClient") as MockClient:
            mock_client = MagicMock()
            # The response must be a plain MagicMock so that .json() and
            # .raise_for_status() work synchronously (not as coroutines).
            mock_response = MagicMock()
            mock_response.json.return_value = {
                "status": "success",
                "message": "Event processed",
                "dedup_key": "test-dedup-123",
            }
            mock_response.raise_for_status = MagicMock()
            mock_client.__aenter__.return_value = mock_client
            mock_client.post = AsyncMock(return_value=mock_response)
            MockClient.return_value = mock_client

            result = await client.trigger_incident(
                summary="Production outage detected",
                source="finops-swarm",
                severity="critical",
                dedup_key="test-dedup-123",
                custom_details={"environment": "prod"},
            )

            assert result["status"] == "success"
            assert result["dedup_key"] == "test-dedup-123"

            # Verify the request payload
            call_kwargs = mock_client.post.call_args[1]
            assert call_kwargs["json"]["event_action"] == "trigger"
            assert call_kwargs["json"]["routing_key"] == "pd-key-123"
            assert call_kwargs["json"]["payload"]["severity"] == "critical"
            assert call_kwargs["json"]["payload"]["custom_details"]["environment"] == "prod"

    @pytest.mark.asyncio
    async def test_resolves_incident(self):
        """Should resolve a previously triggered incident."""
        client = PagerDutyClient(routing_key="pd-key-123")

        with patch("httpx.AsyncClient") as MockClient:
            mock_client = MagicMock()
            mock_response = MagicMock()
            mock_response.json.return_value = {
                "status": "success",
                "message": "Event processed",
            }
            mock_response.raise_for_status = MagicMock()
            mock_client.__aenter__.return_value = mock_client
            mock_client.post = AsyncMock(return_value=mock_response)
            MockClient.return_value = mock_client

            result = await client.resolve_incident(dedup_key="test-dedup-123")
            assert result["status"] == "success"

            call_kwargs = mock_client.post.call_args[1]
            assert call_kwargs["json"]["event_action"] == "resolve"
            assert call_kwargs["json"]["dedup_key"] == "test-dedup-123"

    @pytest.mark.asyncio
    async def test_summary_truncated_to_1024_chars(self):
        """Should truncate summary to 1024 characters (PD limit)."""
        client = PagerDutyClient(routing_key="pd-key-123")
        long_summary = "x" * 2000

        with patch("httpx.AsyncClient") as MockClient:
            mock_client = MagicMock()
            mock_response = MagicMock()
            mock_response.json.return_value = {"status": "success"}
            mock_response.raise_for_status = MagicMock()
            mock_client.__aenter__.return_value = mock_client
            mock_client.post = AsyncMock(return_value=mock_response)
            MockClient.return_value = mock_client

            await client.trigger_incident(
                summary=long_summary,
                source="test",
                severity="error",
            )

            call_kwargs = mock_client.post.call_args[1]
            assert len(call_kwargs["json"]["payload"]["summary"]) == 1024

    @pytest.mark.asyncio
    async def test_raises_on_api_error(self):
        """Should propagate httpx errors."""
        client = PagerDutyClient(routing_key="pd-key-123")

        with patch("httpx.AsyncClient") as MockClient:
            mock_client = MagicMock()
            mock_response = MagicMock()
            mock_response.raise_for_status.side_effect = httpx.HTTPStatusError(
                "402 Payment Required",
                request=MagicMock(),
                response=MagicMock(status_code=402),
            )
            mock_client.__aenter__.return_value = mock_client
            mock_client.post = AsyncMock(return_value=mock_response)
            MockClient.return_value = mock_client

            with pytest.raises(httpx.HTTPStatusError):
                await client.trigger_incident(
                    summary="Test",
                    source="test",
                    severity="warning",
                )
