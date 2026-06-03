"""
Tests for the Slack interactive callback webhook handler.
"""

import hashlib
import hmac
import json
import time
import urllib.parse
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import Request

from finops_swarm.webhooks.approval_handler import (
    verify_slack_signature,
    parse_interactive_payload,
    extract_action_data,
)


class TestVerifySlackSignature:
    """Tests for Slack request signature verification."""

    def test_valid_signature(self):
        """Should return True for a correctly signed request."""
        secret = "my_signing_secret"
        timestamp = str(int(time.time()))
        body = b'payload=%7B%22test%22%3A%22data%22%7D'

        # Build expected signature
        sig_basestring = f"v0:{timestamp}:{body.decode('utf-8')}".encode("utf-8")
        expected_sig = "v0=" + hmac.new(
            secret.encode("utf-8"), sig_basestring, hashlib.sha256
        ).hexdigest()

        # Create mock request
        mock_request = MagicMock(spec=Request)
        mock_request.headers = {
            "X-Slack-Request-Timestamp": timestamp,
            "X-Slack-Signature": expected_sig,
        }

        result = verify_slack_signature(mock_request, body, secret)
        assert result is True

    def test_invalid_signature(self):
        """Should return False for a tampered signature."""
        secret = "my_signing_secret"
        timestamp = str(int(time.time()))
        body = b'payload=%7B%22test%22%3A%22data%22%7D'

        mock_request = MagicMock(spec=Request)
        mock_request.headers = {
            "X-Slack-Request-Timestamp": timestamp,
            "X-Slack-Signature": "v0:invalid_signature",
        }

        result = verify_slack_signature(mock_request, body, secret)
        assert result is False

    def test_old_timestamp_rejected(self):
        """Should reject requests older than 5 minutes."""
        secret = "test_secret"
        old_timestamp = str(int(time.time()) - 600)  # 10 minutes ago
        body = b'payload=test'

        mock_request = MagicMock(spec=Request)
        mock_request.headers = {
            "X-Slack-Request-Timestamp": old_timestamp,
            "X-Slack-Signature": "v0:anything",
        }

        result = verify_slack_signature(mock_request, body, secret)
        assert result is False

    def test_missing_headers_rejected(self):
        """Should return False when headers are missing."""
        secret = "test_secret"
        body = b'payload=test'

        mock_request = MagicMock(spec=Request)
        mock_request.headers = {}

        result = verify_slack_signature(mock_request, body, secret)
        assert result is False


class TestParseInteractivePayload:
    """Tests for parsing the Slack interactive payload."""

    def test_parses_valid_json(self):
        """Should parse a valid JSON payload string."""
        payload_str = json.dumps({"actions": [{"value": "test"}], "user": {"id": "U12345"}})
        result = parse_interactive_payload(payload_str)
        assert result["actions"][0]["value"] == "test"
        assert result["user"]["id"] == "U12345"

    def test_raises_on_invalid_json(self):
        """Should raise HTTPException on invalid JSON."""
        from fastapi import HTTPException

        with pytest.raises(HTTPException, match="Invalid payload JSON"):
            parse_interactive_payload("not-json-at-all")


class TestExtractActionData:
    """Tests for extracting action data from the payload."""

    def test_extracts_approve(self):
        """Should extract approve action correctly."""
        payload = {
            "actions": [
                {
                    "value": json.dumps({
                        "action": "approve",
                        "correlation_id": "abc-123",
                        "workflow_id": "wf-456",
                    }),
                }
            ],
            "user": {"id": "U789"},
        }

        action, corr_id, wf_id, user_id = extract_action_data(payload)
        assert action == "approve"
        assert corr_id == "abc-123"
        assert wf_id == "wf-456"
        assert user_id == "U789"

    def test_extracts_reject(self):
        """Should extract reject action correctly."""
        payload = {
            "actions": [
                {
                    "value": json.dumps({
                        "action": "reject",
                        "correlation_id": "def-456",
                        "workflow_id": "wf-789",
                    }),
                }
            ],
            "user": {"id": "U012"},
        }

        action, corr_id, wf_id, user_id = extract_action_data(payload)
        assert action == "reject"
        assert corr_id == "def-456"
        assert wf_id == "wf-789"

    def test_missing_data_raises(self):
        """Should raise on missing action data."""
        from fastapi import HTTPException

        payload = {
            "actions": [{"value": "not-json"}],
            "user": {"id": "U123"},
        }

        with pytest.raises(HTTPException):
            extract_action_data(payload)


class TestApprovalHandlerEndpoint:
    """Integration-style tests for the /slack/interactive endpoint."""

    @pytest.mark.asyncio
    async def test_handler_returns_ok_for_valid_payload(self):
        """Should return 200 OK for a valid signed request."""
        from fastapi import FastAPI
        from fastapi.testclient import TestClient

        app = FastAPI()
        from finops_swarm.webhooks.approval_handler import router
        app.include_router(router)

        # Build a valid signed payload
        secret = "test_secret"
        timestamp = str(int(time.time()))
        payload_json = json.dumps({
            "type": "block_actions",
            "user": {"id": "U12345"},
            "channel": {"id": "C12345"},
            "message": {"ts": "1234567890.123456"},
            "response_url": "https://hooks.slack.com/actions/T00000000/1234567890",
            "actions": [{
                "action_id": "finops_approve_abc123",
                "value": json.dumps({
                    "action": "approve",
                    "correlation_id": "abc-123",
                    "workflow_id": "test-workflow-id",
                }),
            }],
        })

        # The handler reconstructs the body as payload=<url-encoded-json>.
        # We must compute the signature on the exact same string that
        # the handler will reconstruct.
        encoded_payload = urllib.parse.quote(payload_json, safe='')
        reconstructed_body = f"payload={encoded_payload}"
        sig_basestring = f"v0:{timestamp}:{reconstructed_body}".encode("utf-8")
        signature = "v0=" + hmac.new(
            secret.encode("utf-8"), sig_basestring, hashlib.sha256
        ).hexdigest()

        with patch("finops_swarm.webhooks.approval_handler.SlackConfig") as MockConfig:
            mock_config = MagicMock()
            mock_config.signing_secret = secret
            mock_config.approval_channel_id = "C12345"
            mock_config.bot_token = "xoxb-test-token"
            mock_config.temporal_frontend_url = "localhost:7233"
            mock_config.temporal_namespace = "finops-swarm"
            MockConfig.return_value = mock_config

            with patch("finops_swarm.webhooks.approval_handler.SlackClient") as MockSlack:
                mock_slack_instance = MagicMock()
                mock_slack_instance.get_user_info = AsyncMock(
                    return_value={"real_name": "Test User", "name": "testuser"}
                )
                mock_slack_instance.update_approval_card = AsyncMock()
                mock_slack_instance.add_reaction = AsyncMock()
                MockSlack.return_value = mock_slack_instance

                with patch("finops_swarm.webhooks.approval_handler.TemporalClient") as MockTemporal:
                    mock_temporal_instance = MagicMock()
                    mock_temporal_instance.connect = AsyncMock()
                    MockTemporal.connect = AsyncMock(return_value=mock_temporal_instance)

                    with TestClient(app) as client:
                        response = client.post(
                            "/slack/interactive",
                            data={"payload": payload_json},
                            headers={
                                "X-Slack-Request-Timestamp": timestamp,
                                "X-Slack-Signature": signature,
                            },
                        )

                        assert response.status_code == 200
                        assert response.json() == {"ok": True}
