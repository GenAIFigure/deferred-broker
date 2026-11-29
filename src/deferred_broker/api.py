"""HTTP routes and request schemas."""

from __future__ import annotations

import asyncio
import base64
import json
import secrets
import sqlite3
from collections.abc import Awaitable, Callable
from dataclasses import asdict
from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator

from deferred_broker.auth import check_bearer
from deferred_broker.config import Settings
from deferred_broker.logging import sanitise
from deferred_broker.poller import JobLocks, Poller
from deferred_broker.pricing import PriceTable, money
from deferred_broker.providers.base import (
    Provider,
    ProviderError,
    ToolResult,
    TurnHandle,
    TurnRequest,
)
from deferred_broker.ssrf import Resolver, WebhookURLError, validate_url
from deferred_broker.states import CANCELLABLE, CONTINUABLE, JobState
from deferred_broker.store import (
    Job,
    JobSummary,
    LedgerEntry,
    Store,
    Turn,
    deadline_missed,
    deadline_missed_by,
    utc_day,
)
from deferred_broker.tiers import NoTierFits, choose, estimate_tokens, find_tier

ProviderName = Literal["openai", "google", "fake"]
IDEMPOTENCY_KEY_MAX = 255
# Total time a vendor create may take. httpx timeouts apply per read, so without
# this a slow vendor could hold a submit (and the job's lock) open for hours.
CREATE_CALL_LIMIT_SECONDS = 150.0
# Total time a vendor cancel may take; the job's lock is held meanwhile.
CANCEL_CALL_LIMIT_SECONDS = 30.0
LIST_LIMIT_DEFAULT = 50
LIST_LIMIT_MAX = 200
MAX_TOOLS = 128

public = APIRouter()
router = APIRouter(dependencies=[Depends(check_bearer)])


class SubmitJob(BaseModel):
    model_config = ConfigDict(extra="forbid")

    provider: Literal["openai", "google", "fake", "auto"]
    model: str | dict[ProviderName, str]
    input: str = Field(min_length=1, max_length=1_000_000)
    instructions: str | None = Field(default=None, max_length=100_000)
    deadline: AwareDatetime | None = None
    deadline_hours: float | None = Field(default=None, gt=0, le=24 * 366)
    tier: str | None = Field(default=None, max_length=32)
    turns_expected: int = Field(default=1, ge=1, le=100)
    max_output_tokens: int | None = Field(default=None, ge=1)
    webhook_url: str | None = Field(default=None, max_length=2048)
    metadata: dict[str, str] = Field(default_factory=dict)
    # Vendor tool declarations and extra request fields, in the vendor's own format.
    # Only for a fixed provider; vendor_options keys are allowlisted per adapter.
    tools: list[dict[str, Any]] | None = Field(default=None, max_length=MAX_TOOLS)
    vendor_options: dict[str, Any] | None = None

    @field_validator("metadata")
    @classmethod
    def _small_metadata(cls, value: dict[str, str]) -> dict[str, str]:
        if len(value) > 16:
            raise ValueError("at most 16 metadata keys")
        for key, item in value.items():
            if len(key) > 64 or len(item) > 512:
                raise ValueError("metadata keys up to 64 and values up to 512 characters")
        return value


class ToolResultIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Literal["function_call_output"] = "function_call_output"
    call_id: str = Field(min_length=1, max_length=64)
    output: str = Field(max_length=1_000_000)


class ContinueJob(BaseModel):
    model_config = ConfigDict(extra="forbid")

    input: str | None = Field(default=None, min_length=1, max_length=1_000_000)
    tool_results: list[ToolResultIn] = Field(default_factory=list, max_length=128)
    max_output_tokens: int | None = Field(default=None, ge=1)


# Helpers


def iso(ts: float | None) -> str | None:
    if ts is None:
        return None
    return datetime.fromtimestamp(ts, UTC).isoformat().replace("+00:00", "Z")


def _state(request: Request) -> tuple[Settings, Store, dict[str, Provider], PriceTable]:
    s = request.app.state
    return s.settings, s.store, s.providers, s.prices


def _clock(request: Request) -> float:
    clock: Callable[[], float] = request.app.state.clock
    return clock()


def _locks(request: Request) -> JobLocks:
    poller: Poller = request.app.state.poller
    return poller.locks


def _vendor_http_error(exc: ProviderError) -> HTTPException:
    if exc.status_code == 429 and not exc.outcome_unknown:
        return HTTPException(
            status_code=429,
            detail=(
                "the vendor queue or rate limit is full; retry later "
                f"(vendor answer: {exc.message})"
            ),
        )
    if exc.status_code in (400, 404, 422):
        return HTTPException(status_code=422, detail=f"vendor rejected the request: {exc.message}")
    return HTTPException(status_code=502, detail=exc.message)


def _definite_refusal(exc: ProviderError) -> bool:
    """The vendor answered 4xx, so it did not start the turn."""
    return not exc.outcome_unknown and exc.status_code is not None and 400 <= exc.status_code < 500


async def _vendor_create(call: Awaitable[TurnHandle]) -> TurnHandle:
    try:
        async with asyncio.timeout(CREATE_CALL_LIMIT_SECONDS):
            return await call
    except TimeoutError as exc:
        raise ProviderError(
            f"vendor create did not answer within {CREATE_CALL_LIMIT_SECONDS:.0f} s; "
            "outcome unknown, check the vendor console",
            outcome_unknown=True,
        ) from exc
    except ProviderError:
        raise
    except Exception as exc:
        # An adapter bug or an unexpected answer. Only the type name is shown, because
        # the exception text could hold request data.
        raise ProviderError(
            f"vendor create failed with {type(exc).__name__}; "
            "outcome unknown, check the vendor console",
            outcome_unknown=True,
        ) from exc


def _check_max_output(settings: Settings, requested: int | None) -> None:
    cap = settings.max_output_tokens
    if requested is not None and requested > cap:
        raise HTTPException(
            422,
            f"max_output_tokens {requested} is above the cap set by "
            f"BROKER_MAX_OUTPUT_TOKENS ({cap}); send at most {cap} or raise the variable",
        )


def _max_output(settings: Settings, requested: int | None) -> int:
    cap = settings.max_output_tokens
    return cap if requested is None else min(requested, cap)


def _encode_cursor(job: Job) -> str:
    raw = json.dumps([job.created_at, job.id], separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _decode_cursor(cursor: str) -> tuple[float, str]:
    try:
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
        value = json.loads(raw)
    except ValueError as exc:
        raise HTTPException(422, "invalid cursor") from exc
    if (
        not isinstance(value, list)
        or len(value) != 2
        or isinstance(value[0], bool)
        or not isinstance(value[0], int | float)
        or not isinstance(value[1], str)
    ):
        raise HTTPException(422, "invalid cursor")
    return float(value[0]), value[1]


def _parse_states(values: list[str] | None) -> list[JobState]:
    states: list[JobState] = []
    for value in values or []:
        for part in value.split(","):
            name = part.strip()
            if not name:
                continue
            try:
                states.append(JobState(name))
            except ValueError as exc:
                allowed = ", ".join(s.value for s in JobState)
                raise HTTPException(422, f"unknown state {name!r}; allowed: {allowed}") from exc
    return states


def turn_view(job: Job, turn: Turn, prices: PriceTable) -> dict[str, Any]:
    cost: dict[str, Any] | None = None
    if turn.usage is not None:
        at = turn.finished_at or turn.updated_at
        cost = prices.cost(job.provider, job.model, job.tier, turn.usage, at).as_dict()
    return {
        "seq": turn.seq,
        "vendor_id": turn.vendor_id,
        "state": turn.state.value,
        "vendor_status": turn.vendor_status,
        "output_text": turn.output_text,
        "tool_calls": [asdict(c) for c in turn.tool_calls],
        "usage": asdict(turn.usage) if turn.usage is not None else None,
        "cost": cost,
        "error": turn.error,
        "overdue": turn.overdue,
        "max_output_tokens": turn.max_output_tokens,
        "submitted_at": iso(turn.submitted_at),
        "finished_at": iso(turn.finished_at),
        "next_poll_at": iso(turn.next_poll_at),
    }


def job_view(store: Store, prices: PriceTable, job: Job, now: float) -> dict[str, Any]:
    turns = store.turns_for_job(job.id)
    deliveries = store.deliveries_for_job(job.id) if job.webhook_url else []
    return {
        "id": job.id,
        "provider": job.provider,
        "model": job.model,
        "tier": job.tier,
        "state": job.state.value,
        "overdue": bool(turns and turns[-1].overdue),
        "deadline_missed": deadline_missed(job, turns, now),
        "decision": job.decision_reason,
        "estimated": job.estimate,
        "deadline": iso(job.deadline),
        "worst_case_finish": iso(job.worst_case_finish),
        "turns_expected": job.turns_expected,
        "max_output_tokens": job.max_output_tokens,
        "metadata": job.metadata,
        "tools": job.tools,
        "vendor_options": job.vendor_options,
        "created_at": iso(job.created_at),
        "updated_at": iso(job.updated_at),
        "last_error": job.last_error,
        "turns": [turn_view(job, t, prices) for t in turns],
        "webhook": {
            "url": job.webhook_url,
            "deliveries": [
                {
                    "id": d.id,
                    "event_type": d.event_type,
                    "state": d.state,
                    "attempts": d.attempts,
                    "last_status": d.last_status,
                    "last_error": d.last_error,
                    "delivered_at": iso(d.delivered_at),
                }
                for d in deliveries
            ],
        }
        if job.webhook_url
        else None,
    }


def job_summary(summary: JobSummary, now: float) -> dict[str, Any]:
    """The GET /jobs item: the job without turns and webhook deliveries."""
    job = summary.job
    return {
        "id": job.id,
        "provider": job.provider,
        "model": job.model,
        "tier": job.tier,
        "state": job.state.value,
        "overdue": summary.overdue,
        "deadline": iso(job.deadline),
        "deadline_missed": deadline_missed_by(job, summary.last_finished_at, now),
        "created_at": iso(job.created_at),
        "updated_at": iso(job.updated_at),
        "metadata": job.metadata,
        "last_error": job.last_error,
        "turns": summary.turns,
    }


def _load_job(store: Store, job_id: str) -> Job:
    job = store.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    return job


# Routes


@public.get("/health")
async def health(request: Request) -> JSONResponse:
    """Liveness without a token: counts and ages only, never ids, URLs, models or errors.

    503 when the database is unreachable or the poll dispatcher has not completed a
    scan for longer than ``poller.stall_threshold`` (``max(60 s, 10 x scan interval)``).
    Counts come from a snapshot at most ``PROGRESS_TTL_SECONDS`` old.
    """
    poller: Poller = request.app.state.poller
    db_ok = request.app.state.store.ping()
    counts_ok = db_ok
    try:
        progress = poller.progress(with_counts=db_ok)
    except Exception:
        # A failing count query is a database problem too; show it, never its text.
        counts_ok = False
        progress = poller.progress(with_counts=False)
    healthy = db_ok and counts_ok and not progress.stalled
    age, oldest = progress.last_scan_age_seconds, progress.oldest_overdue_seconds
    body = {
        "status": "ok" if healthy else "degraded",
        "db": "ok" if db_ok else "unreachable",
        "poller": {
            "last_scan_age_seconds": None if age is None else round(age, 1),
            "in_flight": progress.in_flight,
            "due": progress.due,
            "overdue": progress.overdue,
            "oldest_overdue_seconds": None if oldest is None else round(oldest, 1),
            "webhook_queue": progress.webhook_queue,
        },
    }
    return JSONResponse(body, status_code=200 if healthy else 503)


@router.post("/jobs", status_code=202)
async def submit_job(
    body: SubmitJob,
    request: Request,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict[str, Any]:
    settings, store, providers, prices = _state(request)
    now = _clock(request)

    if idempotency_key is not None:
        if not 1 <= len(idempotency_key) <= IDEMPOTENCY_KEY_MAX:
            raise HTTPException(422, f"Idempotency-Key must be 1 to {IDEMPOTENCY_KEY_MAX} chars")
        existing = store.get_job_by_idempotency_key(idempotency_key)
        if existing is not None:
            response.status_code = 200
            return job_view(store, prices, existing, now)

    if body.provider == "auto":
        if body.tools is not None or body.vendor_options is not None:
            raise HTTPException(
                422, "tools and vendor_options are in the vendor's own format; name a provider"
            )
        if not isinstance(body.model, dict) or not body.model:
            raise HTTPException(422, "provider auto needs model as a map {provider: model}")
        models: dict[str, str] = {p: m for p, m in body.model.items() if p in providers}
        if not models:
            raise HTTPException(422, "none of the providers in the model map is enabled")
    else:
        if not isinstance(body.model, str):
            raise HTTPException(422, "model must be a string unless provider is auto")
        if body.provider not in providers:
            raise HTTPException(422, f"provider {body.provider} is not configured")
        models = {str(body.provider): body.model}
        if body.vendor_options:
            try:
                providers[body.provider].check_vendor_options(body.vendor_options)
            except ValueError as exc:
                raise HTTPException(422, str(exc)) from exc

    if body.deadline is not None and body.deadline_hours is not None:
        raise HTTPException(422, "set deadline or deadline_hours, not both")
    deadline: float | None = None
    if body.deadline is not None:
        deadline = body.deadline.timestamp()
    elif body.deadline_hours is not None:
        deadline = now + body.deadline_hours * 3600
    if deadline is None and body.tier is None:
        raise HTTPException(422, "set deadline, deadline_hours or tier")

    if body.webhook_url is not None:
        if settings.webhook_secret is None:
            raise HTTPException(422, "webhook_url needs BROKER_WEBHOOK_SECRET on the broker")
        resolver: Resolver = request.app.state.resolver
        try:
            await validate_url(body.webhook_url, settings, resolver)
        except WebhookURLError as exc:
            raise HTTPException(422, f"webhook_url rejected: {exc}") from exc

    _check_max_output(settings, body.max_output_tokens)
    max_output = _max_output(settings, body.max_output_tokens)
    estimate = estimate_tokens(body.input, body.instructions, max_output, body.turns_expected)
    try:
        decision = choose(
            models=models,
            prices=prices,
            turns_expected=body.turns_expected,
            estimate=estimate,
            now=now,
            deadline=deadline,
            explicit_tier=body.tier,
        )
    except NoTierFits as exc:
        raise HTTPException(422, str(exc)) from exc

    job_id = "job_" + secrets.token_hex(12)
    # A continuation id is only useful when follow-ups are expected. Follow-ups send
    # exactly what the first turn sent, so the job stores it only when it was sent.
    continuation_id = (
        f"broker-{job_id}" if decision.provider == "openai" and body.turns_expected > 1 else None
    )
    provider = providers[decision.provider]
    turn_request = TurnRequest(
        model=decision.model,
        tier=decision.tier.name,
        input=body.input,
        instructions=body.instructions,
        max_output_tokens=max_output,
        continuation_id=continuation_id,
        tools=tuple(body.tools or ()),
        vendor_options=dict(body.vendor_options or {}),
    )

    estimated = decision.cost.as_dict()
    estimated["token_estimate"] = estimate.as_dict()
    job = Job(
        id=job_id,
        provider=decision.provider,
        model=decision.model,
        tier=decision.tier.name,
        state=JobState.SUBMITTING,
        created_at=now,
        updated_at=now,
        deadline=deadline,
        worst_case_finish=now + decision.planned_hours * 3600,
        turns_expected=body.turns_expected,
        max_output_tokens=max_output,
        instructions=body.instructions,
        webhook_url=body.webhook_url,
        metadata=body.metadata,
        decision_reason=decision.reason,
        estimate=estimated,
        continuation_id=continuation_id,
        last_error=None,
        idempotency_key=idempotency_key,
        tools=body.tools or None,
        vendor_options=body.vendor_options or None,
    )
    # Recorded before the vendor call, so a stop during the call leaves a trace.
    # No await between the key lookup above and this insert, so a key is used once.
    # Job and first turn are written together: no job without its turn.
    existing = None
    with store.transaction():
        if idempotency_key is not None:
            existing = store.get_job_by_idempotency_key(idempotency_key)
        if existing is None:
            store.insert_job(job)
            turn = store.insert_turn(
                job_id,
                1,
                decision.tier.target_hours,
                now,
                state=JobState.SUBMITTING,
                max_output_tokens=max_output,
            )
    if existing is not None:
        response.status_code = 200
        return job_view(store, prices, existing, now)
    try:
        handle = await _vendor_create(provider.submit(turn_request))
    except ProviderError as exc:
        failed_at = _clock(request)
        error = sanitise(exc.message)
        with store.transaction():
            store.update_turn(
                turn.id,
                state=JobState.FAILED,
                error=error,
                finished_at=failed_at,
                updated_at=failed_at,
            )
            store.set_job_state(job_id, JobState.FAILED, failed_at, error)
            if _definite_refusal(exc):
                # The vendor started nothing, so a retry with the same key may submit
                # again. The failed job stays on record without the key.
                store.release_idempotency_key(job_id)
        raise _vendor_http_error(exc) from exc

    with store.transaction():
        store.update_turn(turn.id, state=JobState.QUEUED)
        store.set_job_state(job_id, JobState.QUEUED, _clock(request))
        _start_turn(request, turn, provider, handle.vendor_id, handle.status)
    return job_view(store, prices, _load_job(store, job_id), _clock(request))


def _start_turn(
    request: Request, turn: Turn, provider: Provider, vendor_id: str, status: Any
) -> None:
    """Record the vendor id, schedule the first poll and apply the create status.

    Callers hold the job's lock and run this inside ``store.transaction()``.
    """
    store: Store = request.app.state.store
    poller: Poller = request.app.state.poller
    with store.transaction():
        store.update_turn(turn.id, vendor_id=vendor_id, vendor_status=status.vendor_status)
        fresh = store.get_turn(turn.id)
        assert fresh is not None
        poller.schedule(fresh, provider)
        fresh = store.get_turn(turn.id)
        assert fresh is not None
        poller.apply(fresh, status)


@router.get("/jobs")
async def list_jobs(
    request: Request,
    state: Annotated[list[str] | None, Query()] = None,
    provider: ProviderName | None = None,
    created_after: AwareDatetime | None = None,
    created_before: AwareDatetime | None = None,
    limit: int = Query(default=LIST_LIMIT_DEFAULT, ge=1, le=LIST_LIMIT_MAX),
    cursor: str | None = Query(default=None, max_length=512),
) -> dict[str, Any]:
    """Jobs newest first, without turns and webhook deliveries.

    ``state`` may repeat or hold a comma list. ``created_after`` is inclusive and
    ``created_before`` exclusive. ``next_cursor`` is opaque; pass it as ``cursor``
    with the same filters for the next page, ``null`` on the last page.
    """
    store: Store = request.app.state.store
    states = _parse_states(state)
    after = _decode_cursor(cursor) if cursor is not None else None
    rows = store.list_jobs(
        states=states,
        provider=provider,
        created_after=created_after.timestamp() if created_after is not None else None,
        created_before=created_before.timestamp() if created_before is not None else None,
        after=after,
        limit=limit + 1,
    )
    page, more = rows[:limit], len(rows) > limit
    now = _clock(request)
    return {
        "jobs": [job_summary(r, now) for r in page],
        "next_cursor": _encode_cursor(page[-1].job) if more else None,
    }


@router.get("/jobs/{job_id}")
async def get_job(job_id: str, request: Request) -> dict[str, Any]:
    _, store, _, prices = _state(request)
    return job_view(store, prices, _load_job(store, job_id), _clock(request))


@router.post("/jobs/{job_id}/cancel")
async def cancel_job(job_id: str, request: Request) -> dict[str, Any]:
    _load_job(request.app.state.store, job_id)
    async with _locks(request).hold(job_id):
        return await _cancel(job_id, request)


async def _cancel(job_id: str, request: Request) -> dict[str, Any]:
    _, store, providers, prices = _state(request)
    job = _load_job(store, job_id)
    turn = store.latest_turn(job_id)
    if job.state not in CANCELLABLE or turn is None or turn.vendor_id is None:
        raise HTTPException(409, f"cannot cancel a job in state {job.state.value}")
    provider = providers.get(job.provider)
    if provider is None:
        raise HTTPException(409, f"provider {job.provider} is not configured")
    try:
        async with asyncio.timeout(CANCEL_CALL_LIMIT_SECONDS):
            status = await provider.cancel(turn.vendor_id)
    except TimeoutError as exc:
        raise HTTPException(
            502,
            f"vendor cancel did not answer within {CANCEL_CALL_LIMIT_SECONDS:.0f} s; the job "
            "is unchanged and the poller records the outcome if the vendor cancelled it",
        ) from exc
    except ProviderError as exc:
        if exc.status_code is not None and 400 <= exc.status_code < 500:
            raise HTTPException(409, f"vendor refused the cancel: {exc.message}") from exc
        raise HTTPException(502, exc.message) from exc
    poller: Poller = request.app.state.poller
    fresh = store.get_turn(turn.id)
    if fresh is None or fresh.state not in CANCELLABLE:
        # The poller recorded an outcome while the cancel was in flight.
        return job_view(store, prices, _load_job(store, job_id), _clock(request))
    if status.state in (JobState.QUEUED, JobState.IN_PROGRESS):
        # Accepted but not final yet: the poller follows it to the outcome.
        now = _clock(request)
        with store.transaction():
            store.update_turn(turn.id, state=JobState.CANCELLING, updated_at=now)
            store.set_job_state(job_id, JobState.CANCELLING, now)
            poller.schedule(fresh, provider)
    else:
        poller.apply(fresh, status)
    return job_view(store, prices, _load_job(store, job_id), _clock(request))


@router.post("/jobs/{job_id}/continue", status_code=202)
async def continue_job(job_id: str, body: ContinueJob, request: Request) -> dict[str, Any]:
    _load_job(request.app.state.store, job_id)
    # Serialised per job: a second continue waits, then sees the new state and gets 409.
    async with _locks(request).hold(job_id):
        return await _continue(job_id, body, request)


async def _continue(job_id: str, body: ContinueJob, request: Request) -> dict[str, Any]:
    settings, store, providers, prices = _state(request)
    job = _load_job(store, job_id)
    previous = store.latest_vendor_turn(job_id)
    if job.state not in CONTINUABLE or previous is None or previous.vendor_id is None:
        raise HTTPException(409, f"cannot continue a job in state {job.state.value}")
    provider = providers.get(job.provider)
    tier = find_tier(prices, job.provider, job.tier)
    if provider is None or tier is None or not (provider.supports_followups and tier.followups):
        raise HTTPException(409, "follow-ups are not supported for this job")

    resume = job.state is JobState.REQUIRES_CONTINUATION
    if resume:
        if body.input is not None or body.tool_results:
            raise HTTPException(422, "resume of requires_continuation takes no input")
        if previous.continuation_token is None:
            raise HTTPException(409, "the vendor returned no continuation token")
    elif (body.input is None) == (not body.tool_results):
        raise HTTPException(422, "send either input or tool_results")
    if body.tool_results and job.state is not JobState.REQUIRES_ACTION:
        raise HTTPException(409, "tool_results are accepted only in requires_action")

    _check_max_output(settings, body.max_output_tokens)
    max_output = _max_output(settings, body.max_output_tokens or job.max_output_tokens)
    if resume and body.max_output_tokens is None:
        # The vendor asks for a max_output_tokens higher than the tokens generated so far:
        # double the previous turn's value, within the cap.
        cap = settings.max_output_tokens
        before = previous.max_output_tokens or job.max_output_tokens or cap
        if before >= cap:
            raise HTTPException(
                409,
                f"cannot resume: the previous turn already used max_output_tokens {before}, "
                f"the cap set by BROKER_MAX_OUTPUT_TOKENS ({cap}); a resume needs a higher "
                "value, so raise BROKER_MAX_OUTPUT_TOKENS",
            )
        max_output = min(cap, before * 2)

    turn_request = TurnRequest(
        model=job.model,
        tier=job.tier,
        input=body.input,
        instructions=job.instructions,
        max_output_tokens=max_output,
        tool_results=tuple(ToolResult(r.call_id, r.output) for r in body.tool_results),
        continuation_id=job.continuation_id,
        continuation_token=previous.continuation_token if resume else None,
        # Sent again on every turn: Google does not carry turn-scoped fields over, and
        # the OpenAI function calling guide passes tools again with previous_response_id.
        tools=tuple(job.tools or ()),
        vendor_options=dict(job.vendor_options or {}),
    )
    # Recorded before the vendor call, as on POST /jobs: a stop during the call leaves a
    # submitting turn, which the startup sweep marks failed with a note on the job.
    # Between the vendor answer and the vendor_id write below there is no await.
    # The retention purge skips every job whose lock is held or waited for
    # (JobLocks.is_busy), and continue_job counts as a user of the lock from before it
    # waits, so the purge on the event loop cannot remove this job while the request runs.
    # A purge outside that guard (Store.purge_finished called directly, or a second
    # process on the same database, which is not supported) still could; then the caller
    # gets the 404 of a purged job rather than a 500.
    last = store.latest_turn(job_id)
    if last is None:
        raise HTTPException(status_code=404, detail="job not found")
    try:
        turn = store.insert_turn(
            job_id,
            last.seq + 1,
            tier.target_hours,
            _clock(request),
            state=JobState.SUBMITTING,
            max_output_tokens=max_output,
        )
    except sqlite3.IntegrityError:
        raise HTTPException(status_code=404, detail="job not found") from None
    try:
        handle = await _vendor_create(provider.continue_(previous.vendor_id, turn_request))
    except ProviderError as exc:
        # The job keeps its state and can be continued again; the attempt stays on record.
        failed_at = _clock(request)
        store.update_turn(
            turn.id,
            state=JobState.FAILED,
            error=sanitise(exc.message),
            finished_at=failed_at,
            updated_at=failed_at,
        )
        raise _vendor_http_error(exc) from exc

    now = _clock(request)
    with store.transaction():
        store.update_turn(turn.id, state=JobState.QUEUED, updated_at=now)
        store.set_job_state(job_id, JobState.QUEUED, now)
        _start_turn(request, turn, provider, handle.vendor_id, handle.status)
    return job_view(store, prices, _load_job(store, job_id), _clock(request))


@router.get("/savings")
async def savings(request: Request, since: AwareDatetime | None = None) -> dict[str, Any]:
    _, store, _, prices = _state(request)
    start = since.timestamp() if since is not None else None
    # The ledger keeps one row per UTC day, so ``since`` counts from the start of its day.
    counted_from = _day_start(start) if start is not None else None
    # One query and the sums in a worker thread, off the event loop.
    totals = await asyncio.to_thread(
        _savings_totals, store, utc_day(start) if start is not None else None
    )
    return {
        "since": iso(start),
        "counted_from": iso(counted_from),
        "price_table_date": prices.version,
        # The operator price file loaded now; ledger rows keep the prices of their time.
        "operator_price_version": prices.operator_version,
        "note": (
            "List-price savings computed from vendor usage, the repository price table and "
            "the operator price file if one is loaded, not from invoices. Each turn's costs "
            "are frozen at the price in force when the turn finished. Unpriced turns are "
            "counted but excluded from the money totals."
        ),
        "totals": totals,
    }


def _day_start(ts: float) -> float:
    moment = datetime.fromtimestamp(ts, UTC)
    return datetime(moment.year, moment.month, moment.day, tzinfo=UTC).timestamp()


def _savings_totals(store: Store, since_day: str | None) -> list[dict[str, Any]]:
    """Sum the savings ledger per provider and tier, over days and models."""
    entries: list[LedgerEntry] = store.ledger_entries(since_day)
    groups: dict[tuple[str, str], dict[str, Any]] = {}
    for entry in entries:
        group = groups.setdefault(
            (entry.provider, entry.tier),
            {
                "jobs": 0,
                "turns": 0,
                "unpriced_turns": 0,
                "tokens": dict.fromkeys(
                    ("input", "cached_input", "output", "thinking", "tool_use"), 0
                ),
                "standard": Decimal(0),
                "actual": Decimal(0),
            },
        )
        group["jobs"] += entry.jobs
        group["turns"] += entry.turns
        group["unpriced_turns"] += entry.unpriced_turns
        tokens = group["tokens"]
        tokens["input"] += entry.input_tokens
        tokens["cached_input"] += entry.cached_input_tokens
        tokens["output"] += entry.output_tokens
        tokens["thinking"] += entry.thinking_tokens
        tokens["tool_use"] += entry.tool_use_tokens
        group["standard"] += entry.standard_usd
        group["actual"] += entry.actual_usd

    totals = []
    for (provider_name, tier_name), group in sorted(groups.items()):
        totals.append(
            {
                "provider": provider_name,
                "tier": tier_name,
                "jobs": group["jobs"],
                "turns": group["turns"],
                "unpriced_turns": group["unpriced_turns"],
                "tokens": group["tokens"],
                "standard_cost_usd": money(group["standard"]),
                "actual_cost_usd": money(group["actual"]),
                "savings_usd": money(group["standard"] - group["actual"]),
            }
        )
    return totals
