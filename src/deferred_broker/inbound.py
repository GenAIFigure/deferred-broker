"""Receiver for OpenAI webhook events.

Verification follows the Standard Webhooks scheme as implemented in the
vendor SDK (openai-python, src/openai/lib/_webhooks.py) and the spec
(standard-webhooks/spec/standard-webhooks.md): signed content
``{webhook-id}.{webhook-timestamp}.{raw body}``, HMAC-SHA256, base64, secret
``whsec_`` prefix base64-decoded, 300 second tolerance both ways. The OpenAI
docs text itself does not state the prefix handling or the tolerance.

A valid event only schedules an immediate re-fetch of the response through
the adapter. Payload fields other than ``data.id`` are never used for state.
"""

from __future__ import annotations

import json

from fastapi import APIRouter, HTTPException, Request

from deferred_broker.guard import WEBHOOK_MAX_BODY_BYTES
from deferred_broker.logging import get_logger
from deferred_broker.webhooks import verify

log = get_logger(__name__)
router = APIRouter()

TOLERANCE_SECONDS = 300
RESPONSE_EVENTS = {
    "response.completed",
    "response.cancelled",
    "response.failed",
    "response.incomplete",
}
# RequestGuard stops larger bodies before they are read; this check is a second line.
MAX_BODY_BYTES = WEBHOOK_MAX_BODY_BYTES


@router.post("/webhooks/openai", include_in_schema=False)
async def openai_webhook(request: Request) -> dict[str, str]:
    settings = request.app.state.settings
    if settings.openai_webhook_secret is None:
        raise HTTPException(status_code=404, detail="Not Found")
    body = await request.body()
    if len(body) > MAX_BODY_BYTES:
        raise HTTPException(status_code=413, detail="payload too large")
    headers = {k.lower(): v for k, v in request.headers.items()}
    if not verify(
        settings.openai_webhook_secret.get_secret_value(),
        headers,
        body,
        now=request.app.state.clock(),
        tolerance=TOLERANCE_SECONDS,
    ):
        raise HTTPException(status_code=400, detail="invalid webhook signature")
    try:
        event = json.loads(body)
        event_type = event.get("type")
        response_id = event.get("data", {}).get("id")
    except (ValueError, AttributeError):
        return {"status": "ignored"}
    if event_type not in RESPONSE_EVENTS or not isinstance(response_id, str):
        return {"status": "ignored"}
    store = request.app.state.store
    turn = store.find_turn_by_vendor_id("openai", response_id)
    if turn is None:
        return {"status": "ignored"}
    await request.app.state.poller.poke(turn)
    log.info("webhook scheduled re-fetch", extra={"turn_id": turn.id, "event": event_type})
    return {"status": "scheduled"}
