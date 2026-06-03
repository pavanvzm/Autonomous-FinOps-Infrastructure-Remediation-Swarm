"""
Tests for the SlackClient wrapper.
"""

from unittest.mock import MagicMock, patch

import pytest
from slack_sdk.errors import SlackApiError

from finops_swarm.clients.slack_client import SlackClient


class TestSlackClient:
    """Tests for the SlackClient wrapper."""

    @pytest.fixture
    def slack_client(self):
        """A SlackClient instance with a test token."""
        from finops_swarm.config import SlackConfig
        return SlackClient(config=SlackConfig(bot_token="test-token"))

    def test_init_no_token_raises_on_use(self, slack_client):
        """Should raise if methods are called without a token configured."""
        # Token is empty from default config — use should fail
        with pytest.raises(RuntimeError, match="SLACK_BOT_TOKEN is not configured"):
            slack_client._get_client()

    @pytest.mark.asyncio
    async def test_send_approval_card_success(self, slack_client):
        """Should return ts and channel on success."""
        mock_webclient = MagicMock()
        mock_webclient.chat_postMessage.return_value = {
            "ts": "1234567890.123456",
            "channel": "C12345",
        }
        slack_client._client = mock_webclient

        result = await slack_client.send_approval_card(
            channel="C12345",
            blocks=[{"type": "section", "text": {"type": "mrkdwn", "text": "test"}}],
        )

        assert result["ts"] == "1234567890.123456"
        assert result["channel"] == "C12345"
        mock_webclient.chat_postMessage.assert_called_once()

    @pytest.mark.asyncio
    async def test_send_approval_card_slack_error(self, slack_client):
        """Should raise SlackApiError on failure."""
        mock_webclient = MagicMock()
        mock_response = MagicMock()
        mock_response.data = {"error": "channel_not_found"}
        mock_webclient.chat_postMessage.side_effect = SlackApiError(
            message="channel_not_found",
            response=mock_response,
        )
        slack_client._client = mock_webclient

        with pytest.raises(SlackApiError):
            await slack_client.send_approval_card(
                channel="INVALID",
                blocks=[{"type": "section", "text": {"type": "mrkdwn", "text": "test"}}],
            )

    @pytest.mark.asyncio
    async def test_update_approval_card(self, slack_client):
        """Should call chat_update with correct params."""
        mock_webclient = MagicMock()
        mock_webclient.chat_update.return_value = {
            "ts": "9876543210.654321",
            "channel": "C12345",
        }
        slack_client._client = mock_webclient

        result = await slack_client.update_approval_card(
            channel="C12345",
            message_ts="1234567890.123456",
            blocks=[{"type": "section", "text": {"type": "mrkdwn", "text": "Updated"}}],
        )

        assert result["ts"] == "9876543210.654321"
        mock_webclient.chat_update.assert_called_once_with(
            channel="C12345",
            ts="1234567890.123456",
            blocks=[{"type": "section", "text": {"type": "mrkdwn", "text": "Updated"}}],
            text="FinOps Remediation Update",
        )

    @pytest.mark.asyncio
    async def test_get_user_info(self, slack_client):
        """Should parse user info from Slack response."""
        mock_webclient = MagicMock()
        mock_webclient.users_info.return_value = {
            "user": {
                "id": "U12345",
                "name": "john.doe",
                "real_name": "John Doe",
                "profile": {
                    "email": "john@example.com",
                    "display_name": "John",
                },
            },
        }
        slack_client._client = mock_webclient

        result = await slack_client.get_user_info("U12345")

        assert result["user_id"] == "U12345"
        assert result["real_name"] == "John Doe"
        assert result["email"] == "john@example.com"

    @pytest.mark.asyncio
    async def test_get_user_info_fallback_on_error(self, slack_client):
        """Should return fallback data when Slack API fails."""
        mock_webclient = MagicMock()
        mock_response = MagicMock()
        mock_response.data = {"error": "user_not_found"}
        mock_webclient.users_info.side_effect = SlackApiError(
            message="user_not_found",
            response=mock_response,
        )
        slack_client._client = mock_webclient

        result = await slack_client.get_user_info("UINVALID")

        assert result["user_id"] == "UINVALID"
        assert result["name"] == "unknown"
        assert result["email"] == ""

    @pytest.mark.asyncio
    async def test_send_ephemeral_error(self, slack_client):
        """Should call chat_postEphemeral."""
        mock_webclient = MagicMock()
        mock_webclient.chat_postEphemeral.return_value = {"ok": True}
        slack_client._client = mock_webclient

        result = await slack_client.send_ephemeral_error(
            channel="C12345",
            user_id="U12345",
            error_message="Something went wrong",
        )

        assert result["ok"] is True
        mock_webclient.chat_postEphemeral.assert_called_once_with(
            channel="C12345",
            user="U12345",
            text="🚨 Error: Something went wrong",
        )

    @pytest.mark.asyncio
    async def test_add_reaction(self, slack_client):
        """Should call reactions_add."""
        mock_webclient = MagicMock()
        mock_webclient.reactions_add.return_value = {"ok": True}
        slack_client._client = mock_webclient

        result = await slack_client.add_reaction(
            channel="C12345",
            message_ts="1234567890.123456",
            reaction="white_check_mark",
        )

        assert result["ok"] is True
        mock_webclient.reactions_add.assert_called_once_with(
            channel="C12345",
            timestamp="1234567890.123456",
            name="white_check_mark",
        )
