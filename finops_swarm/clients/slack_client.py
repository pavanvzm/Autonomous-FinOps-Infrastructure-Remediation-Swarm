"""
Slack API client for the FinOps Swarm HITL approval system.

Provides higher-level access to the Slack Web API for:
  - Sending interactive Block Kit approval messages
  - Updating messages after user interaction
  - Sending ephemeral messages for error reporting
  - Looking up user info for audit trails
"""

import asyncio
import logging
from typing import Optional

from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError

from finops_swarm.config import SlackConfig, config as app_config

logger = logging.getLogger(__name__)


class SlackClient:
    """
    Wrapper around the Slack WebClient for the FinOps Swarm.

    All public async methods use asyncio.to_thread() to run the
    synchronous Slack SDK calls in a thread pool, keeping the
    event loop responsive.

    Usage:
        client = SlackClient()
        response = await client.send_approval_card(
            channel="C12345",
            blocks=[...],
            text="Approval Request",
        )
        message_ts = response["ts"]
    """

    def __init__(self, config: Optional[SlackConfig] = None):
        self.config = config or app_config.slack
        self._client: Optional[WebClient] = None

    def _get_client(self) -> WebClient:
        """Lazy-initialize the Slack WebClient."""
        if self._client is None:
            if not self.config.bot_token:
                raise RuntimeError(
                    "SLACK_BOT_TOKEN is not configured. "
                    "Set the SLACK_BOT_TOKEN environment variable."
                )
            self._client = WebClient(token=self.config.bot_token)
        return self._client

    async def _run_sync(self, fn, *args, **kwargs):
        """Run a synchronous Slack SDK call in a thread pool."""
        return await asyncio.to_thread(fn, *args, **kwargs)

    # ═══════════════════════════════════════════════════════════
    #  Public API
    # ═══════════════════════════════════════════════════════════

    async def send_approval_card(
        self,
        channel: str,
        blocks: list[dict],
        text: str = "FinOps Remediation Approval Request",
    ) -> dict:
        """
        Send an interactive approval card to a Slack channel.

        Args:
            channel: Slack channel ID (e.g., "C12345").
            blocks: Block Kit block list from slack_block_kit builder.
            text: Fallback text for notifications.

        Returns:
            The Slack API response dict containing 'ts' (message timestamp)
            and 'channel' fields for the sent message.
        """
        client = self._get_client()

        def _post():
            return client.chat_postMessage(
                channel=channel,
                blocks=blocks,
                text=text,
                # Disable link unfurling for cleaner display
                unfurl_links=False,
                unfurl_media=False,
            )

        try:
            response = await self._run_sync(_post)
            logger.info(
                f"Sent approval card to channel {channel} "
                f"(ts: {response['ts']})"
            )
            return {"ts": response["ts"], "channel": response["channel"]}
        except SlackApiError as e:
            logger.error(
                f"Failed to send approval card to {channel}: {e.response['error']}"
            )
            raise

    async def update_approval_card(
        self,
        channel: str,
        message_ts: str,
        blocks: list[dict],
        text: str = "FinOps Remediation Update",
    ) -> dict:
        """
        Update (replace) an existing approval card after user interaction.

        Used to replace the Approve/Reject buttons with a status message
        after the user has made a decision.

        Args:
            channel: Slack channel ID.
            message_ts: Timestamp of the original message to update.
            blocks: New Block Kit blocks to display.
            text: Updated fallback text.

        Returns:
            The Slack API response dict.
        """
        client = self._get_client()

        def _update():
            return client.chat_update(
                channel=channel,
                ts=message_ts,
                blocks=blocks,
                text=text,
            )

        try:
            response = await self._run_sync(_update)
            logger.info(
                f"Updated approval card in {channel} at ts={message_ts}"
            )
            return {"ts": response["ts"], "channel": response["channel"]}
        except SlackApiError as e:
            logger.error(
                f"Failed to update approval card: {e.response['error']}"
            )
            raise

    async def send_ephemeral_error(
        self,
        channel: str,
        user_id: str,
        error_message: str,
    ) -> dict:
        """
        Send an ephemeral error message visible only to a specific user.

        Args:
            channel: Slack channel ID.
            user_id: Slack user ID to show the message to.
            error_message: Error description.

        Returns:
            The Slack API response dict.
        """
        client = self._get_client()

        def _post():
            return client.chat_postEphemeral(
                channel=channel,
                user=user_id,
                text=f"🚨 Error: {error_message}",
            )

        try:
            response = await self._run_sync(_post)
            return {"ok": response["ok"]}
        except SlackApiError as e:
            logger.error(
                f"Failed to send ephemeral error to {user_id}: {e.response['error']}"
            )
            raise

    async def get_user_info(self, user_id: str) -> dict:
        """
        Get user profile information for audit trail.

        Args:
            user_id: Slack user ID.

        Returns:
            User info dict with 'name', 'real_name', 'email', etc.
        """
        client = self._get_client()

        def _info():
            return client.users_info(user=user_id)

        try:
            response = await self._run_sync(_info)
            user = response["user"]
            return {
                "user_id": user["id"],
                "name": user.get("name", ""),
                "real_name": user.get("real_name", ""),
                "email": user.get("profile", {}).get("email", ""),
                "display_name": user.get("profile", {}).get("display_name", ""),
            }
        except SlackApiError as e:
            logger.warning(
                f"Failed to get user info for {user_id}: {e.response['error']}"
            )
            return {
                "user_id": user_id,
                "name": "unknown",
                "real_name": "Unknown User",
                "email": "",
                "display_name": "unknown",
            }

    async def add_reaction(self, channel: str, message_ts: str, reaction: str) -> dict:
        """Add a reaction emoji to a message (for status indication)."""
        client = self._get_client()

        def _react():
            return client.reactions_add(
                channel=channel,
                timestamp=message_ts,
                name=reaction,
            )

        try:
            response = await self._run_sync(_react)
            return {"ok": response["ok"]}
        except SlackApiError as e:
            logger.debug(f"Failed to add reaction {reaction}: {e.response['error']}")
            return {"ok": False}
