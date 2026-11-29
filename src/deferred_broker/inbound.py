"""Receiver for OpenAI webhook events.

Verification follows the Standard Webhooks scheme as implemented in the
vendor SDK (openai-python, src/openai/lib/_webhooks.py) and the spec
(standard-webhooks/spec/standard-webhooks.md): signed content
``{webhook-id}.{webhook-timestamp}.{raw body}``, HMAC-SHA256, base64, secret
``whsec_`` prefix base64-decoded, 300 second tolerance both ways. The OpenAI
docs text itself does not state the prefix handling or the tolerance.

A valid event only schedules an immediate re-fetch of the response through
the adapter. Payload fields other than ``data.id`` are never used for state.

The verified ``webhook-id`` is kept for the rest of the signature window, so a
vendor retry or a replay of the same delivery is answered 200 ``duplicate`` and
schedules nothing again. An event for a response id that no turn has (yet) is answered
``ignored`` and not kept, so a repeat of it is handled again. The handler never waits
for the job's lock: the re-fetch request is stored with the turn
(``Poller.request_poll``) and stays open until a fetch that started after it is
recorded, so neither a cancel that reschedules the turn nor a restart can drop it while
the webhook-id makes the vendor's retry a duplicate.
"""

from __future__ import annotations

import hashlib
import json

from fastapi import APIRouter, HTTPException, Request

from deferred_broker.guard import WEBHOOK_MAX_BODY_BYTES
from deferred_broker.logging import get_logger
from deferred_broker.poller import Poller
from deferred_broker.store import Store
from deferred_broker.webhooks import verify

log = get_logger(__name__)
router = APIRouter()

TOLERANCE_SECONDS = 300
# How long a verified webhook-id is kept. A delivery verifies while its timestamp is
# within TOLERANCE_SECONDS of the clock in either direction, so the same signed
# delivery can verify again until at most 2 x TOLERANCE_SECONDS after it first came
# in; one more minute covers small clock steps.
SEEN_ID_SECONDS = 2 * TOLERANCE_SECONDS + 60
RESPONSE_EVENTS = {
    "response.completed",
    "response.cancelled",
    "response.failed",
    "response.incomplete",
}
# RequestGuard stops larger bodies before they are read; this check is a second line.
MAX_BODY_BYTES = WEBHOOK_MAX_BODY_BYTES
# Longer verified ids are kept as their SHA-256, so a row stays small whatever the
# header size limit of the server in front.
SEEN_ID_MAX_CHARS = 128


def seen_id_key(webhook_id: str) -> str:
    """The form a verified webhook-id is kept in: itself, or a digest when long."""
    if len(webhook_id) <= SEEN_ID_MAX_CHARS:
        return webhook_id
    return "sha256:" + hashlib.sha256(webhook_id.encode()).hexdigest()


@router.post("/webhooks/openai", include_in_schema=False)
async def openai_webhook(request: Request) -> dict[str, str]:
    settings = request.app.state.settings
    if settings.openai_webhook_secret is None:
        raise HTTPException(status_code=404, detail="Not Found")
    body = await request.body()
    if len(body) > MAX_BODY_BYTES:
        raise HTTPException(status_code=413, detail="payload too large")
    headers = {k.lower(): v for k, v in request.headers.items()}
    now: float = request.app.state.clock()
    if not verify(
        settings.openai_webhook_secret.get_secret_value(),
        headers,
        body,
        now=now,
        tolerance=TOLERANCE_SECONDS,
    ):
        raise HTTPException(status_code=400, detail="invalid webhook signature")
    try:
        event = json.loads(body)
        event_type = event.get("type")
        response_id = event.get("data", {}).get("id")
    except (ValueError, AttributeError):
        event_type, response_id = None, None
    store: Store = request.app.state.store
    poller: Poller = request.app.state.poller
    response_event = event_type in RESPONSE_EVENTS and isinstance(response_id, str)
    # Synchronous from here: the id and the poll request commit together, so a stop
    # cannot keep the id (and drop the vendor's retry as a duplicate) without the poll.
    with store.transaction():
        turn = store.find_turn_by_vendor_id("openai", response_id) if response_event else None
        if response_event and turn is None:
            # No turn has this vendor id, or not yet: the event can come in while the
            # create that returns the id is still in flight. Nothing was done, so there
            # is nothing to deduplicate, and keeping the webhook-id would make a repeat
            # of this delivery a duplicate once the id is recorded, when it could ask for
            # the fetch. A repeat costs one lookup by vendor id, as a duplicate does.
            log.info("webhook event for no known turn, not kept as seen")
            return {"status": "ignored"}
        if not store.record_inbound_delivery(
            "openai", seen_id_key(headers["webhook-id"]), now + SEEN_ID_SECONDS, now
        ):
            log.info("webhook delivery seen before, not scheduled again")
            return {"status": "duplicate"}
        if turn is None or not poller.request_poll(turn):
            return {"status": "ignored"}
    log.info("webhook scheduled re-fetch", extra={"turn_id": turn.id, "event": event_type})
    return {"status": "scheduled"}
