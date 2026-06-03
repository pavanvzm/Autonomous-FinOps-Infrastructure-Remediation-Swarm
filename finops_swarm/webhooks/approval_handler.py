"""
Slack interactive callback handler for the HITL approval workflow.

This module provides a FastAPI route that receives Slack interactive
payloads (button clicks) and dispatches Temporal signals to the
corresponding RemediationOrchestrator workflow.

Architecture:
  1. User clicks Approve/Reject in Slack
  2. Slack sends POST to /slack/interactive with the payload
  3. This handler verifies the request signature
  4. Parses the action and extracts the workflow_id
  5. Sends a Temporal signal (approve/reject) to the workflow
  6. Updates the Slack message to show the decision
  7. Returns 200 OK to Slack immediately

Security:
  - All requests are verified using Slack's signing secret
  - Temporal signal payloads include the Slack user_id for audit
"""

import asyncio
import hashlib
import hmac
import json
import logging
import urllib.parse
from datetime import datetime, timezone
from typing import Optional

from fastapi import APIRouter, Form, HTTPException, Request
from fastapi.responses import JSONResponse
from temporalio.client import Client as TemporalClient

from finops_swarm.clients.slack_block_kit import (
    build_approved_card,
    build_rejected_card,
    build_error_card,
)
from finops_swarm.clients.slack_client import SlackClient
from finops_swarm.config import SlackConfig

logger = logging.getLogger(__name__)

# ── FastAPI router for Slack interactive endpoints ────────────
router = APIRouter()


def verify_slack_signature(
    request: Request,
    body_bytes: bytes,
    signing_secret: str,
) -> bool:
    """
    Verify the X-Slack-Signature header to authenticate requests.

    Uses a constant-time comparison to prevent timing attacks.
    Rejects requests older than 5 minutes (replay protection).
    """
    timestamp = request.headers.get("X-Slack-Request-Timestamp", "")
    signature = request.headers.get("X-Slack-Signature", "")

    # Replay protection: reject requests older than 5 minutes
    try:
        request_ts = int(timestamp)
        if abs(datetime.now(timezone.utc).timestamp() - request_ts) > 60 * 5:
            logger.warning("Slack request timestamp is too old — possible replay attack")
            return False
    except (ValueError, TypeError):
        return False

    # Reconstruct the signature
    sig_basestring = f"v0:{timestamp}:{body_bytes.decode('utf-8')}".encode("utf-8")
    expected_signature = "v0=" + hmac.new(
        signing_secret.encode("utf-8"),
        sig_basestring,
        hashlib.sha256,
    ).hexdigest()

    # Constant-time comparison
    return hmac.compare_digest(expected_signature, signature)


def parse_interactive_payload(payload: str) -> dict:
    """
    Parse the Slack interactive payload form field.

    The payload is a JSON string inside a form-data field named 'payload'.
    """
    try:
        return json.loads(payload)
    except json.JSONDecodeError as e:
        logger.error(f"Failed to parse Slack payload JSON: {e}")
        raise HTTPException(status_code=400, detail="Invalid payload JSON")


def extract_action_data(payload: dict) -> tuple[str, str, str, str]:
    """
    Extract (action, correlation_id, workflow_id, user_id) from a Slack payload.

    Raises HTTPException if required fields are missing.
    """
    try:
        action_data = json.loads(payload["actions"][0]["value"])
        action = action_data["action"]
        correlation_id = action_data["correlation_id"]
        workflow_id = action_data["workflow_id"]
        user_id = payload["user"]["id"]
    except (KeyError, ValueError, IndexError) as e:
        logger.error(f"Missing or invalid action data in Slack payload: {e}")
        raise HTTPException(status_code=400, detail="Invalid action payload")

    return action, correlation_id, workflow_id, user_id


# ═══════════════════════════════════════════════════════════════
#  Route: POST /slack/interactive
# ═══════════════════════════════════════════════════════════════


@router.post("/slack/interactive")
async def handle_slack_interactive(
    request: Request,
    payload: str = Form(...),
):
    """
    Handle Slack interactive component callbacks (button clicks).

    This endpoint:
      1. Verifies the Slack request signature
      2. Parses the action (approve/reject)
      3. Updates the Slack message immediately (optimistic update)
      4. Dispatches a Temporal signal in the background
      5. Returns 200 OK to Slack

    The Temporal dispatch runs as a background task to avoid blocking
    the Slack request beyond the 3-second acknowledgement window.
    """
    # ── 1. Verify signature ──────────────────────────────
    slack_config = SlackConfig()
    # Reconstruct the body as Slack would have sent it (payload=<url-encoded-json>)
    # We cannot use await request.body() here because FastAPI's Form() already
    # consumed the stream to extract the `payload` field.
    # Slack sends the payload as URL-encoded form data, so we must re-encode it
    # to match the exact string Slack signed.
    body_str = f"payload={urllib.parse.quote(payload, safe='')}"
    body_bytes = body_str.encode("utf-8")
    if not verify_slack_signature(request, body_bytes, slack_config.signing_secret):
        raise HTTPException(status_code=403, detail="Invalid Slack signature")

    # ── 2. Parse payload ─────────────────────────────────
    data = parse_interactive_payload(payload)
    action, correlation_id, workflow_id, user_id = extract_action_data(data)

    channel = data.get("channel", {}).get("id", slack_config.approval_channel_id)
    message_ts = data.get("message", {}).get("ts", "")
    response_url = data.get("response_url", "")
    action_id = data["actions"][0].get("action_id", "")

    logger.info(
        f"Slack interaction: action={action}, user={user_id}, "
        f"workflow={workflow_id[:24]}..."
    )

    # ── 3. Update Slack message immediately (optimistic) ──
    slack_client = SlackClient(slack_config)

    # Fetch user info for audit trail
    user_info = await slack_client.get_user_info(user_id)
    user_display = user_info.get("real_name") or user_info.get("name") or user_id

    try:
        if action == "approve":
            new_blocks = build_approved_card(
                approved_by=user_id,
                resource_id=data.get("resource_id", ""),
                workflow_id=workflow_id,
            )
            await slack_client.update_approval_card(
                channel=channel,
                message_ts=message_ts,
                blocks=new_blocks,
                text=f"✅ Remediation approved by {user_display}",
            )
            await slack_client.add_reaction(channel, message_ts, "white_check_mark")

        elif action == "reject":
            reason = _extract_reason(data)
            new_blocks = build_rejected_card(
                rejected_by=user_id,
                reason=reason,
                resource_id=data.get("resource_id", ""),
            )
            await slack_client.update_approval_card(
                channel=channel,
                message_ts=message_ts,
                blocks=new_blocks,
                text=f"❌ Remediation rejected by {user_display}",
            )
            await slack_client.add_reaction(channel, message_ts, "x")

        else:
            logger.warning(f"Unknown Slack action: {action}")
            return JSONResponse(content={"text": f"Unknown action: {action}"}, status_code=400)

    except Exception as e:
        logger.error(f"Failed to update Slack card: {e}")
        # Don't fail the request — the Temporal signal is more important

    # ── 4. Dispatch Temporal Signal (fire-and-forget) ────
    asyncio.create_task(
        _dispatch_temporal_signal(
            temporal_url=slack_config.temporal_frontend_url,
            namespace=slack_config.temporal_namespace,
            workflow_id=workflow_id,
            action=action,
            user_id=user_id,
            user_name=user_display,
            correlation_id=correlation_id,
        )
    )

    # ── 5. Return 200 OK ─────────────────────────────────
    return {"ok": True}


# ═══════════════════════════════════════════════════════════════
#  Temporal Signal Dispatch
# ═══════════════════════════════════════════════════════════════


async def _dispatch_temporal_signal(
    temporal_url: str,
    namespace: str,
    workflow_id: str,
    action: str,
    user_id: str,
    user_name: str,
    correlation_id: str,
) -> None:
    """
    Send a signal to the Temporal RemediationOrchestrator workflow.

    This is called after the Slack card has been updated, so even
    if the Temporal signal fails, the user already sees the update.
    The Temporal workflow will time out if the signal never arrives.

    Args:
        temporal_url: Temporal server frontend address.
        namespace: Temporal namespace.
        workflow_id: Target workflow ID.
        action: 'approve' or 'reject'.
        user_id: Slack user ID who clicked.
        user_name: Human-readable user name.
        correlation_id: Correlation ID for traceability.
    """
    try:
        client = await TemporalClient.connect(
            temporal_url,
            namespace=namespace,
        )
        handle = client.get_workflow_handle(workflow_id)

        if action == "approve":
            await handle.signal("approve", approved_by=user_name)
            logger.info(
                f"Sent approve signal to workflow {workflow_id[:24]}..."
            )
        elif action == "reject":
            await handle.signal("reject", approved_by=user_name, reason="Declined via Slack")
            logger.info(
                f"Sent reject signal to workflow {workflow_id[:24]}..."
            )
    except Exception as e:
        logger.error(
            f"Failed to send {action} signal to workflow "
            f"{workflow_id[:24]}...: {e}"
        )


# ═══════════════════════════════════════════════════════════════
#  Helpers
# ═══════════════════════════════════════════════════════════════


def _extract_reason(payload: dict) -> Optional[str]:
    """
    Extract a rejection reason from the Slack payload.

    Currently returns a simple "Declined via Slack" message.
    In the future, this could pull from a text input field
    in the Block Kit modal.
    """
    # Placeholder for future modal-based rejection reason collection
    return "Declined via Slack interactive buttons"
