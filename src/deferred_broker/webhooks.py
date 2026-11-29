"""Outbound webhooks: Standard Webhooks signing, persisted queue, retries.

Signature (https://github.com/standard-webhooks/standard-webhooks):
``webhook-signature: v1,<base64 HMAC-SHA256(key, "{id}.{timestamp}.{body}")>``.
A secret with the ``whsec_`` prefix is base64-decoded after the prefix;
any other secret is used as raw UTF-8 bytes.

Each receiver has its own keys (``BROKER_WEBHOOK_ENDPOINTS``). A job records the
registration (its prefix) that its ``webhook_url`` matched at submit, and every
delivery of the job is signed with that registration's keys as they are configured
when the delivery is sent. Every key of the endpoint signs, space-separated, so a
receiver can rotate. Signing never moves to another registration: when the recorded
one is removed, a broader prefix that still covers the URL does not take over. When a
more specific prefix added later covers the URL, the path now belongs to another
receiver, so the recorded registration does not sign for it either. A delivery whose
registration is gone or no longer owns the URL, or that is older than
``BROKER_WEBHOOK_MAX_AGE_SECONDS``, is given up without being signed or sent, with the
reason recorded.

Each delivery, DNS lookup and connect included, is bounded as a whole by
``BROKER_WEBHOOK_TIMEOUT_SECONDS``. Up to ``BROKER_WEBHOOK_CONCURRENCY``
deliveries run at once, and the loop never waits for a running one, so a
slow receiver holds one slot and delays no other job. Every failed attempt,
whatever raised, is counted and backed off, so a delivery is never retried
in a tight loop.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import hmac
import json
import math
import random
import re
import secrets
import time
from collections.abc import Callable
from datetime import UTC, datetime

import httpx

from deferred_broker.config import (
    ENDPOINTS_VAR,
    Settings,
    WebhookEndpoint,
    endpoint_for,
    registered_endpoint,
    url_match_key,
    webhook_key,
)
from deferred_broker.logging import get_logger, sanitise
from deferred_broker.ssrf import WebhookURLError, check_shape
from deferred_broker.states import JobState
from deferred_broker.store import Delivery, Job, Store, deadline_missed_by

log = get_logger(__name__)

EVENT_STATES = {
    JobState.COMPLETED,
    JobState.FAILED,
    JobState.CANCELLED,
    JobState.INCOMPLETE,
    JobState.REQUIRES_ACTION,
    JobState.REQUIRES_CONTINUATION,
}


# Unix seconds as ASCII digits; 12 digits reach the year 33658. Python's int() also
# takes signs, underscores, spaces and non-ASCII digits, and a long value overflows
# the float subtraction below (an unauthenticated 500 before the signature check).
_TIMESTAMP = re.compile(r"[0-9]{1,12}")


def secret_bytes(secret: str) -> bytes:
    return webhook_key(secret)


def capped_growth(base: float, factor: float, attempts: int, cap: float) -> float:
    """``min(cap, base * factor**attempts)`` without overflow for any ``attempts``.

    ``factor**attempts`` overflows a float (OverflowError) long before the
    count stops growing, so the cap is decided in log space first.
    """
    if attempts <= 0 or factor <= 1.0:
        return min(cap, base)
    if attempts * math.log(factor) >= math.log(cap / base):
        return cap
    return min(cap, base * factor**attempts)


def sign(secret: str, msg_id: str, timestamp: int, body: bytes) -> str:
    signed = f"{msg_id}.{timestamp}.".encode() + body
    digest = hmac.new(secret_bytes(secret), signed, hashlib.sha256).digest()
    return "v1," + base64.b64encode(digest).decode()


def verify(
    secret: str,
    headers: dict[str, str],
    body: bytes,
    *,
    now: float,
    tolerance: int = 300,
) -> bool:
    """Verify Standard Webhooks headers. Used for inbound OpenAI events and in tests.

    Mirrors the vendor SDK (openai/lib/_webhooks.py): several space-separated
    ``v1,<sig>`` values may be present, the timestamp must be within
    ``tolerance`` seconds in both directions, and comparison is constant time.
    """
    msg_id = headers.get("webhook-id")
    stamp = headers.get("webhook-timestamp")
    header = headers.get("webhook-signature")
    if not msg_id or not stamp or not header:
        return False
    if not _TIMESTAMP.fullmatch(stamp):
        return False
    timestamp = int(stamp)
    if abs(now - timestamp) > tolerance:
        return False
    try:
        expected = sign(secret, msg_id, timestamp, body)
    except ValueError:
        return False
    for candidate in header.split():
        if hmac.compare_digest(candidate.encode(), expected.encode()):
            return True
    return False


def _type_name(exc: BaseException) -> str:
    """``RuntimeError`` for builtins, ``binascii.Error`` otherwise; never the message."""
    kind = type(exc)
    return (
        kind.__qualname__
        if kind.__module__ == "builtins"
        else f"{kind.__module__}.{kind.__qualname__}"
    )


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, UTC).isoformat().replace("+00:00", "Z")


class WebhookQueue:
    def __init__(
        self,
        store: Store,
        settings: Settings,
        client: httpx.AsyncClient,
        *,
        clock: Callable[[], float] = time.time,
        rand: Callable[[], float] = random.random,
    ) -> None:
        self._store = store
        self._settings = settings
        self._client = client
        self._clock = clock
        self._rand = rand
        self._wake = asyncio.Event()
        self._running: dict[str, asyncio.Task[None]] = {}

    def _signing_endpoint(self, job: Job) -> tuple[WebhookEndpoint | None, str]:
        """The registration that signs for ``job`` now, or None with the reason."""
        endpoints = self._settings.webhook_endpoints
        if job.webhook_endpoint is None:
            # Submit records the registration with every webhook_url. A job without one
            # has no keys to sign with: never sent, and no registration is guessed from
            # the URL, which could hand signing to a broader prefix.
            return None, (
                f"the job has no recorded webhook endpoint registration in {ENDPOINTS_VAR}; "
                "not sent"
            )
        endpoint = registered_endpoint(job.webhook_endpoint, endpoints)
        if endpoint is None:
            # The operator removed the registration: its keys are gone, and so is the
            # permission to send there. Another prefix covering the URL is not used.
            return None, (
                "the webhook endpoint this job was submitted under is no longer registered "
                f"in {ENDPOINTS_VAR}; not sent"
            )
        # The recorded registration must still own the URL. When the operator has since
        # delegated the URL's path to another receiver (a longer prefix with its own
        # key), that receiver is not the one the event was meant for: neither key signs
        # and nothing is sent. The registry only changes at a restart and this runs
        # before every attempt, so a delivery waiting for a retry is caught as well.
        owner = endpoint_for(job.webhook_url or "", endpoints)
        if owner is None or url_match_key(owner.prefix) != url_match_key(endpoint.prefix):
            return None, (
                f"the webhook_url is now covered by another endpoint in {ENDPOINTS_VAR} "
                "than the one this job was submitted under; not sent"
            )
        return endpoint, ""

    def enqueue(self, job: Job, state: JobState, output_text: str | None) -> Delivery | None:
        if job.webhook_url is None or state not in EVENT_STATES:
            return None
        now = self._clock()
        # Figures over all turns in one query, without loading the turns themselves.
        stats = self._store.turn_stats(job.id)
        # Metadata is the caller's own string map, size-limited at submit.
        payload: dict[str, object] = {
            "type": f"job.{state.value}",
            "job_id": job.id,
            "state": state.value,
            "created_at": _iso(now),
            "summary": {
                "provider": job.provider,
                "model": job.model,
                "tier": job.tier,
                "turns": stats.count,
                "overdue": stats.overdue,
                "deadline_missed": deadline_missed_by(job, stats.last_finished_at, now),
                "error": job.last_error,
                "metadata": job.metadata,
            },
        }
        if self._settings.webhook_include_output:
            payload["output_text"] = output_text
        delivery = Delivery(
            id="msg_" + secrets.token_hex(12),
            job_id=job.id,
            event_type=str(payload["type"]),
            payload=json.dumps(payload, separators=(",", ":")),
            state="pending",
            attempts=0,
            next_attempt_at=now,
            created_at=now,
            last_status=None,
            last_error=None,
            delivered_at=None,
        )
        self._store.insert_delivery(delivery)
        self._wake.set()
        return delivery

    def backoff(self, attempts: int) -> float:
        """Exponential backoff with full jitter."""
        s = self._settings
        ceiling = capped_growth(
            s.webhook_backoff_start_seconds, 2.0, attempts, s.webhook_backoff_cap_seconds
        )
        return self._rand() * ceiling

    async def deliver(self, delivery: Delivery) -> None:
        settings = self._settings
        job = self._store.get_job(delivery.job_id)
        now = self._clock()
        attempts = delivery.attempts + 1
        status: int | None = None
        error: str | None = None
        # Checked before anything is signed or connected: after a downtime longer than
        # the maximum age, an old event must not reach the receiver with a fresh signature.
        if now - delivery.created_at >= settings.webhook_max_age_seconds:
            self._give_up(
                delivery,
                now,
                "older than BROKER_WEBHOOK_MAX_AGE_SECONDS "
                f"({settings.webhook_max_age_seconds:g} s); not sent",
            )
            return
        if job is None or job.webhook_url is None:
            error = "job or webhook_url missing"
        else:
            limit = settings.webhook_timeout_seconds
            try:
                check_shape(job.webhook_url, settings)
                endpoint, reason = self._signing_endpoint(job)
                if endpoint is None:
                    self._give_up(delivery, now, reason)
                    return
                body = delivery.payload.encode()
                timestamp = int(now)
                # Signed inside the try: whatever fails here is one counted attempt.
                headers = {
                    "content-type": "application/json",
                    "user-agent": "deferred-broker",
                    "webhook-id": delivery.id,
                    "webhook-timestamp": str(timestamp),
                    "webhook-signature": " ".join(
                        sign(key.get_secret_value(), delivery.id, timestamp, body)
                        for key in endpoint.keys
                    ),
                }
                request = self._client.build_request(
                    "POST", job.webhook_url, content=body, headers=headers
                )
                # A total limit: httpx timeouts apply per read, so a receiver that
                # sends one byte at a time could otherwise hold the request for hours.
                async with asyncio.timeout(limit):
                    # stream=True: the response body is never read.
                    response = await self._client.send(request, stream=True)
                    await response.aclose()
                status = response.status_code
                if not 200 <= status < 300:
                    error = f"HTTP {status}" + (
                        " (redirects are not followed)" if 300 <= status < 400 else ""
                    )
            except WebhookURLError as exc:
                error = str(exc)
            except httpx.HTTPError as exc:
                error = f"{type(exc).__name__}: {exc}"
            except TimeoutError:
                error = f"delivery took longer than BROKER_WEBHOOK_TIMEOUT_SECONDS ({limit:g} s)"
            except Exception as exc:
                # Only the type: the message of an unexpected error may quote request data.
                error = f"unexpected {_type_name(exc)} while preparing or sending the delivery"

        if error is None:
            self._store.update_delivery(
                delivery.id,
                state="delivered",
                attempts=attempts,
                next_attempt_at=now,
                last_status=status,
                last_error=None,
                delivered_at=now,
            )
            return
        self._record_failure(delivery, attempts, now, status, error)

    def _give_up(self, delivery: Delivery, now: float, error: str) -> None:
        """Fail a delivery for good without an attempt: nothing was signed or sent."""
        log.warning("webhook delivery given up", extra={"delivery_id": delivery.id})
        self._store.update_delivery(
            delivery.id,
            state="failed",
            attempts=delivery.attempts,
            next_attempt_at=now,
            last_status=delivery.last_status,
            last_error=error,
            delivered_at=None,
        )

    def _record_failure(
        self, delivery: Delivery, attempts: int, now: float, status: int | None, error: str
    ) -> None:
        """Count a failed attempt and back off, or give up after the attempt or age limit."""
        settings = self._settings
        too_old = now - delivery.created_at >= settings.webhook_max_age_seconds
        give_up = attempts >= settings.webhook_max_attempts or too_old
        log.warning(
            "webhook delivery failed",
            extra={"delivery_id": delivery.id, "attempt": attempts, "give_up": give_up},
        )
        self._store.update_delivery(
            delivery.id,
            state="failed" if give_up else "pending",
            attempts=attempts,
            next_attempt_at=now + self.backoff(attempts),
            last_status=status,
            last_error=sanitise(error),
            delivered_at=None,
        )

    def start_due(self) -> list[asyncio.Task[None]]:
        """Start due deliveries in free slots and return their tasks without waiting."""
        free = self._settings.webhook_concurrency - len(self._running)
        if free <= 0:
            return []
        due = self._store.due_deliveries(self._clock(), free + len(self._running))
        started = []
        for delivery in [d for d in due if d.id not in self._running][:free]:
            task = asyncio.create_task(self._deliver_in_slot(delivery))
            self._running[delivery.id] = task
            started.append(task)
        return started

    async def _deliver_in_slot(self, delivery: Delivery) -> None:
        try:
            await self.deliver(delivery)
        except Exception as exc:
            # deliver() records its own failures; this is a bug or a store error. Count the
            # attempt anyway, so the delivery is backed off instead of restarted at once.
            log.exception("webhook delivery error", extra={"delivery_id": delivery.id})
            try:
                self._record_failure(
                    delivery,
                    delivery.attempts + 1,
                    self._clock(),
                    None,
                    f"unexpected {_type_name(exc)} in the webhook dispatcher",
                )
            except Exception:
                log.exception("could not record the webhook failure")
        finally:
            self._running.pop(delivery.id, None)
            self._wake.set()  # a slot is free

    async def run_once(self) -> int:
        """Start what is due and wait for those deliveries (used by tests)."""
        started = self.start_due()
        await asyncio.gather(*started)
        return len(started)

    async def run(self, interval: float = 1.0) -> None:
        try:
            while True:
                self._wake.clear()
                try:
                    self.start_due()
                except Exception:
                    log.exception("webhook loop error")
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._wake.wait(), timeout=interval)
        finally:
            for task in list(self._running.values()):
                task.cancel()
