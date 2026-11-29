"""HTTP routes and request schemas."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import math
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
from deferred_broker.config import Settings, endpoint_for
from deferred_broker.logging import get_logger, sanitise
from deferred_broker.poller import JobLocks, Poller
from deferred_broker.pricing import USAGE_UNBILLED, PriceTable, charge, money
from deferred_broker.providers.base import (
    Provider,
    ProviderError,
    ToolResult,
    TurnHandle,
    TurnRequest,
)
from deferred_broker.ssrf import (
    ResolveBusy,
    Resolver,
    ResolveTimeout,
    WebhookURLError,
    check_shape,
    vet_host,
)
from deferred_broker.states import CANCELLABLE, CONTINUABLE, JobState
from deferred_broker.store import (
    DeliveryHead,
    Job,
    JobSummary,
    LedgerEntry,
    Store,
    Turn,
    deadline_missed_by,
    utc_day,
)
from deferred_broker.tiers import (
    NoTierFits,
    best_effort_decision,
    choose,
    estimate_tokens,
    find_tier,
)
from deferred_broker.tool_policy import check_tool_bounds, check_tools, tools_for_view
from deferred_broker.webhooks import WebhookQueue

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
# Job detail shows the latest turns and deliveries only, so its size and the work to
# build it do not grow with a job's history; the rest is paged from
# GET /jobs/{id}/turns and GET /jobs/{id}/deliveries.
JOB_VIEW_TURNS = 20
JOB_VIEW_DELIVERIES = 20
PAGE_LIMIT_DEFAULT = 20
PAGE_LIMIT_MAX = 50
# The largest SQLite INTEGER (signed 64 bit). A larger query value cannot be bound and
# raised OverflowError; turn seqs never come near it.
SQLITE_INTEGER_MAX = 2**63 - 1

log = get_logger(__name__)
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

    # The seq of the job's latest turn as the caller saw it, in any state. A continue
    # whose after_turn is not the latest turn any more (another continue came first, or
    # the last attempt failed) gets 409, so one decision of the caller starts one turn.
    after_turn: int = Field(ge=1)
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


def _refusal_basis(exc: ProviderError) -> str | None:
    """The usage_basis of a turn whose create failed with ``exc``.

    A definite refusal started nothing at the vendor, so the turn is unbilled: the
    savings ledger counts it under unbilled_turns at zero cost, in the transaction that
    records the failure (Store.update_turn ledgers a turn when finished_at is set). Any
    other failure may have started and billed the turn: no basis here, and
    Store.update_turn records it as ``uncounted`` (token counts unknown), so the ledger
    counts it as unconfirmed with an unknown amount.
    """
    return USAGE_UNBILLED if _definite_refusal(exc) else None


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


def _encode_cursor(created_at: float, item_id: str) -> str:
    raw = json.dumps([created_at, item_id], separators=(",", ":")).encode()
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
    try:
        created_at = float(value[0])
    except OverflowError as exc:
        # An integer too large for a float; the broker never writes one.
        raise HTTPException(422, "invalid cursor") from exc
    # JSON as Python reads it also allows Infinity, NaN and 1e400 (inf).
    if not math.isfinite(created_at):
        raise HTTPException(422, "invalid cursor")
    return created_at, value[1]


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
    billing: str | None = None
    if turn.finished_at is not None:
        # The class and cost the savings ledger froze for this turn (pricing.charge):
        # zero for an unbilled outcome, unpriced without known token counts.
        charged = charge(
            prices,
            job.provider,
            job.model,
            job.tier,
            turn.usage,
            turn.usage_basis,
            turn.vendor_tier,
            turn.finished_at,
        )
        billing, cost = charged.billing, charged.cost.as_dict()
    elif turn.usage is not None:
        # A turn still running: its usage so far, not counted in the ledger yet.
        at = turn.updated_at
        cost = prices.cost(job.provider, job.model, job.tier, turn.usage, at).as_dict()
    return {
        "seq": turn.seq,
        "vendor_id": turn.vendor_id,
        "state": turn.state.value,
        "vendor_status": turn.vendor_status,
        # The service tier the vendor says it used, as the vendor names it.
        "vendor_tier": turn.vendor_tier,
        "output_text": turn.output_text,
        # The model's refusal explanation (OpenAI refusal content), kept apart from output.
        "refusal": turn.refusal,
        "tool_calls": [asdict(c) for c in turn.tool_calls],
        "usage": asdict(turn.usage) if turn.usage is not None else None,
        "usage_basis": turn.usage_basis,
        "billing": billing,
        "cost": cost,
        "error": turn.error,
        "overdue": turn.overdue,
        "max_output_tokens": turn.max_output_tokens,
        "submitted_at": iso(turn.submitted_at),
        "finished_at": iso(turn.finished_at),
        "next_poll_at": iso(turn.next_poll_at),
    }


def _shown_decision(prices: PriceTable, job: Job) -> str | None:
    """The decision job detail shows instead of the stored one, or None to show it as is."""
    tier = find_tier(prices, job.provider, job.tier)
    return None if tier is None else best_effort_decision(tier, job.decision_reason)


def _worst_case_finish(prices: PriceTable, job: Job) -> str | None:
    """The finish bound, or None when the job's tier has no vendor completion target.

    The column is NOT NULL, so a best-effort job stores its submission time; the
    tier catalogue decides at read time, which also covers jobs from before 1.3.
    """
    tier = find_tier(prices, job.provider, job.tier)
    if tier is None or tier.best_effort:
        return None
    return iso(job.worst_case_finish)


def delivery_view(d: DeliveryHead) -> dict[str, Any]:
    return {
        "id": d.id,
        "event_type": d.event_type,
        "state": d.state,
        "attempts": d.attempts,
        "last_status": d.last_status,
        "last_error": d.last_error,
        "delivered_at": iso(d.delivered_at),
    }


def job_view(store: Store, prices: PriceTable, job: Job, now: float) -> dict[str, Any]:
    """Job detail with the latest JOB_VIEW_TURNS turns and JOB_VIEW_DELIVERIES deliveries.

    ``turn_count`` and ``webhook.delivery_count`` give the totals; flags over all turns
    (overdue, deadline_missed) are computed in SQL, not from the shown turns.
    """
    stats = store.turn_stats(job.id)
    turns = store.recent_turns(job.id, JOB_VIEW_TURNS)
    shown = _shown_decision(prices, job)
    deliveries = (
        store.delivery_heads(job.id, JOB_VIEW_DELIVERIES, latest=True) if job.webhook_url else []
    )
    return {
        "id": job.id,
        "provider": job.provider,
        "model": job.model,
        "tier": job.tier,
        "state": job.state.value,
        "overdue": stats.overdue,
        "deadline_missed": deadline_missed_by(job, stats.last_finished_at, now),
        # A best-effort job stored before 1.3 recorded "plans 0h"; the view words it as
        # 1.3 does, next to the null worst_case_finish, and keeps the stored text.
        "decision": shown or job.decision_reason,
        "recorded_decision": job.decision_reason if shown else None,
        "estimated": job.estimate,
        "deadline": iso(job.deadline),
        "worst_case_finish": _worst_case_finish(prices, job),
        "turns_expected": job.turns_expected,
        "max_output_tokens": job.max_output_tokens,
        "metadata": job.metadata,
        # Rows stored by 1.2.0 may still hold credentials the submit check now refuses,
        # or nest deeper than the response serialiser reaches.
        "tools": tools_for_view(job.tools),
        "vendor_options": job.vendor_options,
        "created_at": iso(job.created_at),
        "updated_at": iso(job.updated_at),
        "last_error": job.last_error,
        # The latest turns, oldest first; GET /jobs/{id}/turns pages through all of them.
        "turns": [turn_view(job, t, prices) for t in turns],
        "turn_count": stats.count,
        "webhook": {
            "url": job.webhook_url,
            # The BROKER_WEBHOOK_ENDPOINTS prefix whose keys sign; null until bound.
            "endpoint": job.webhook_endpoint,
            # The latest deliveries, oldest first; GET /jobs/{id}/deliveries pages them all.
            "deliveries": [delivery_view(d) for d in deliveries],
            "delivery_count": store.delivery_count(job.id),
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

    # Before anything is stored: declarations nested too deep could be stored but never
    # serialised again (job detail would fail for good), and every turn resends them.
    bounds_problem = check_tool_bounds(body.tools, body.vendor_options)
    if bounds_problem is not None:
        raise HTTPException(422, bounds_problem)
    # Before anything is stored: a credential in a tool declaration would be kept and
    # shown in job detail. The message names paths only, never a value.
    tool_problem = check_tools(body.tools)
    if tool_problem is not None:
        raise HTTPException(422, tool_problem)

    # The registration the webhook_url matches now; the job keeps it, so a later change
    # of the registry never moves signing to another prefix.
    webhook_endpoint: str | None = None
    if body.webhook_url is not None:
        if not settings.webhook_endpoints:
            raise HTTPException(422, "webhook_url needs BROKER_WEBHOOK_ENDPOINTS on the broker")
        resolver: Resolver = request.app.state.resolver
        try:
            target = check_shape(body.webhook_url, settings)
            # Before DNS: an unregistered host costs no lookup.
            endpoint = endpoint_for(body.webhook_url, settings.webhook_endpoints)
            if endpoint is None:
                raise WebhookURLError("it matches no endpoint in BROKER_WEBHOOK_ENDPOINTS")
            webhook_endpoint = endpoint.prefix
            await vet_host(target.host, target.port, resolver, settings.webhook_allow_private)
        except (ResolveBusy, ResolveTimeout) as exc:
            # Both are transient on the broker's side, not a fault of the URL.
            raise HTTPException(503, str(exc), headers={"Retry-After": "5"}) from exc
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
        # A best-effort tier has no bound; the NOT NULL column then holds the submission
        # time and job_view shows null (see _worst_case_finish).
        worst_case_finish=now + (decision.planned_hours or 0.0) * 3600,
        turns_expected=body.turns_expected,
        max_output_tokens=max_output,
        instructions=body.instructions,
        webhook_url=body.webhook_url,
        webhook_endpoint=webhook_endpoint,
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
        if exc.vendor_id is not None:
            # The vendor accepted the turn under this id; only its answer could not be
            # read. Failing the job would leave a billable vendor job untracked, so the
            # id is kept and the poller reads the status from the vendor.
            with store.transaction():
                store.update_turn(turn.id, state=JobState.QUEUED, updated_at=failed_at)
                store.set_job_state(job_id, JobState.QUEUED, failed_at)
                _start_unparsed_turn(request, turn, exc.vendor_id, exc.message)
            return job_view(store, prices, _load_job(store, job_id), _clock(request))
        error = sanitise(exc.message)
        webhooks: WebhookQueue = request.app.state.webhooks
        with store.transaction():
            store.update_turn(
                turn.id,
                state=JobState.FAILED,
                error=error,
                finished_at=failed_at,
                updated_at=failed_at,
                usage_basis=_refusal_basis(exc),
            )
            failed = store.set_job_state(job_id, JobState.FAILED, failed_at, error)
            if _definite_refusal(exc):
                # The vendor started nothing, so a retry with the same key may submit
                # again. The failed job stays on record without the key.
                store.release_idempotency_key(job_id)
            # The job is final from here: its job.failed event commits with it, built
            # by the same code as every other final state.
            webhooks.enqueue(failed, JobState.FAILED, None)
        raise _vendor_http_error(exc) from exc
    except BaseException as exc:
        # The request task was cancelled (the client went away, the server is stopping)
        # while the create was outstanding. Recorded before the cancellation goes on,
        # with no await in between, so the write itself cannot be cancelled.
        _record_interrupted_submit(request, turn, exc)
        raise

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


def _start_unparsed_turn(request: Request, turn: Turn, vendor_id: str, message: str) -> None:
    """Record the vendor id of a create answer that could not be parsed, and poll it now.

    The turn is already ``queued``. The first poll is due at once, because the broker
    knows nothing about the turn's state; the job's ``last_error`` says why. Callers
    run this inside ``store.transaction()``.
    """
    store: Store = request.app.state.store
    now = _clock(request)
    note = sanitise(
        f"{message}; the broker keeps the vendor id and reads the status from the vendor"
    )
    with store.transaction():
        store.update_turn(
            turn.id, vendor_id=vendor_id, next_poll_at=now, poll_attempts=0, updated_at=now
        )
        store.set_job_error(turn.job_id, note, now)


def _interrupted(exc: BaseException) -> str:
    """How a request ended before the vendor answered its create (no request data)."""
    if isinstance(exc, asyncio.CancelledError):
        return "the request was cancelled before the vendor answered the create"
    return f"the request ended with {type(exc).__name__} before the vendor answered the create"


def _record_interrupted_submit(request: Request, turn: Turn, exc: BaseException) -> None:
    """Fail a first create that a cancelled request left without an answer.

    Synchronous, called from the except clause before the cancellation goes on. Like
    any unknown outcome: the job and its turn are failed, job.failed is queued with
    them, and the Idempotency-Key stays bound, because the vendor may have accepted the
    create. If the write fails the job stays in submitting, and the startup sweep fails
    it (``Poller.fail_stale_submits``).
    """
    store: Store = request.app.state.store
    webhooks: WebhookQueue = request.app.state.webhooks
    failed_at = _clock(request)
    error = sanitise(f"{_interrupted(exc)}; outcome unknown, check the vendor console")
    try:
        with store.transaction():
            store.update_turn(
                turn.id,
                state=JobState.FAILED,
                error=error,
                finished_at=failed_at,
                updated_at=failed_at,
            )
            failed = store.set_job_state(turn.job_id, JobState.FAILED, failed_at, error)
            webhooks.enqueue(failed, JobState.FAILED, None)
    except Exception:
        log.exception(
            "could not record an interrupted create",
            extra={"job_id": turn.job_id, "turn_id": turn.id},
        )


def _record_interrupted_followup(request: Request, turn: Turn, exc: BaseException) -> None:
    """Fail a follow-up create that a cancelled request left without an answer.

    Synchronous, called from the except clause while the job's lock is still held and
    before the cancellation goes on: the lock must never be free while the reservation
    says submitting, or the next continuation calls the vendor again on the same
    predecessor. The turn and the job's last_error get the outcome unknown note, as for
    a create that timed out. If the write fails the turn stays in submitting:
    ``_continue`` refuses a continuation after it and the startup sweep fails it.
    """
    store: Store = request.app.state.store
    failed_at = _clock(request)
    note = _failed_followup_note(turn.seq, refused=False)
    error = sanitise(f"{note}; {_interrupted(exc)}")
    try:
        with store.transaction():
            store.update_turn(
                turn.id,
                state=JobState.FAILED,
                error=error,
                finished_at=failed_at,
                updated_at=failed_at,
            )
            store.set_job_error(turn.job_id, error, failed_at)
    except Exception:
        log.exception(
            "could not record an interrupted follow-up create",
            extra={"job_id": turn.job_id, "turn_id": turn.id},
        )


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
        "next_cursor": _encode_cursor(page[-1].job.created_at, page[-1].job.id) if more else None,
    }


@router.get("/jobs/{job_id}")
async def get_job(job_id: str, request: Request) -> dict[str, Any]:
    _, store, _, prices = _state(request)
    return job_view(store, prices, _load_job(store, job_id), _clock(request))


@router.get("/jobs/{job_id}/turns")
async def list_turns(
    job_id: str,
    request: Request,
    after_seq: int = Query(default=0, ge=0, le=SQLITE_INTEGER_MAX),
    limit: int = Query(default=PAGE_LIMIT_DEFAULT, ge=1, le=PAGE_LIMIT_MAX),
) -> dict[str, Any]:
    """Turns with a seq above ``after_seq``, oldest first, in the job detail's shape.

    ``after_seq`` runs from 0 to 2**63 - 1 (SQLite's INTEGER range); above it is 422.
    ``next_after_seq`` is the value for the next page, ``null`` on the last page.
    """
    _, store, _, prices = _state(request)
    job = _load_job(store, job_id)
    rows = store.turns_after(job_id, after_seq, limit + 1)
    page, more = rows[:limit], len(rows) > limit
    return {
        "turns": [turn_view(job, t, prices) for t in page],
        "next_after_seq": page[-1].seq if more else None,
    }


@router.get("/jobs/{job_id}/deliveries")
async def list_deliveries(
    job_id: str,
    request: Request,
    limit: int = Query(default=PAGE_LIMIT_DEFAULT, ge=1, le=PAGE_LIMIT_MAX),
    cursor: str | None = Query(default=None, max_length=512),
) -> dict[str, Any]:
    """Webhook deliveries of the job, oldest first, as job detail shows them.

    ``next_cursor`` is opaque; pass it as ``cursor`` for the next page, ``null`` on
    the last page.
    """
    store: Store = request.app.state.store
    _load_job(store, job_id)
    after = _decode_cursor(cursor) if cursor is not None else None
    rows = store.delivery_heads(job_id, limit + 1, after=after)
    page, more = rows[:limit], len(rows) > limit
    return {
        "deliveries": [delivery_view(d) for d in page],
        "next_cursor": _encode_cursor(page[-1].created_at, page[-1].id) if more else None,
    }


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
        # Accepted but not final yet: the poller follows it to the outcome. An inbound
        # event that came in during the cancel asked for a fetch now; schedule keeps that
        # earlier time instead of the backoff (Poller.schedule).
        now = _clock(request)
        with store.transaction():
            store.update_turn(turn.id, state=JobState.CANCELLING, updated_at=now)
            store.set_job_state(job_id, JobState.CANCELLING, now)
            poller.schedule(fresh, provider)
    else:
        poller.apply(fresh, status)
    return job_view(store, prices, _load_job(store, job_id), _clock(request))


@router.post("/jobs/{job_id}/continue", status_code=202)
async def continue_job(
    job_id: str,
    body: ContinueJob,
    request: Request,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict[str, Any]:
    if idempotency_key is not None and not 1 <= len(idempotency_key) <= IDEMPOTENCY_KEY_MAX:
        raise HTTPException(422, f"Idempotency-Key must be 1 to {IDEMPOTENCY_KEY_MAX} chars")
    _load_job(request.app.state.store, job_id)
    # Serialised per job: a second continue waits for the first. With the same
    # Idempotency-Key it then answers with the first one's result; otherwise its
    # after_turn is no longer the latest turn and it gets 409.
    async with _locks(request).hold(job_id):
        return await _continue(job_id, body, request, response, idempotency_key)


def _continue_digest(body: ContinueJob) -> str:
    """SHA-256 of the validated request, so a replay can be told from a new request."""
    canonical = json.dumps(body.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def _replay_continue(
    store: Store,
    prices: PriceTable,
    job: Job,
    reserved: Turn,
    last: Turn,
    digest: str,
    response: Response,
    now: float,
) -> dict[str, Any]:
    """Answer a /continue whose Idempotency-Key already reserved a turn; no vendor call.

    A 200 carries ``continuation``, the reserved turn itself: the job view around it is
    current and may no longer show that turn.
    """
    if reserved.request_hash != digest:
        raise HTTPException(
            422,
            f"this Idempotency-Key was used for turn {reserved.seq} of this job with a "
            "different after_turn or body; send a new key for a new continuation",
        )
    if reserved.state is JobState.SUBMITTING:
        raise HTTPException(
            409,
            f"the continuation with this Idempotency-Key is turn {reserved.seq}, and "
            f"{_still_submitting(reserved.seq)}; nothing was sent again",
        )
    if reserved.vendor_id is None:
        # Answering 200 here would show the job in its earlier state, as if this
        # continuation had worked; say what happened to it instead. No vendor id only
        # means the broker recorded none: unless the vendor refused the turn, it may
        # have started and billed it, so the answer must not say it did not.
        refused = (reserved.error or "").startswith(_refused_note_start(reserved.seq))
        outcome = (
            "which the vendor refused, so it started nothing"
            if refused
            else f"which ended {reserved.state.value} without a vendor id the broker could "
            "record; the vendor may have started and billed it"
        )
        raise HTTPException(
            409,
            f"the continuation with this Idempotency-Key is turn {reserved.seq}, {outcome} "
            f"({reserved.error or 'no detail'}); nothing was sent again. To continue, "
            f"send after_turn {last.seq} with a new Idempotency-Key",
        )
    response.status_code = 200
    return _continuation_view(store, prices, job, reserved, now)


def _continuation_view(
    store: Store, prices: PriceTable, job: Job, turn: Turn, now: float
) -> dict[str, Any]:
    """The job view plus ``continuation``: the turn this /continue reserved, read by id.

    The same in the first answer and in every replay. The job view is the job as it is
    now: its latest turn may be a later one, and it holds only the latest JOB_VIEW_TURNS
    turns, so a replay could not tell its own outcome from it.
    """
    reserved = store.get_turn(turn.id) or turn
    view = job_view(store, prices, job, now)
    view["continuation"] = {
        "seq": reserved.seq,
        "state": reserved.state.value,
        "turn": turn_view(job, reserved, prices),
    }
    return view


def _still_submitting(seq: int) -> str:
    return (
        f"turn {seq} is still submitting: the broker has no outcome for its vendor create "
        "yet, which the vendor may have accepted, so a continuation after it could start a "
        "second vendor turn; read the job again later (a create whose outcome could not be "
        "recorded is marked failed, with a note, when the broker restarts)"
    )


def _refused_note_start(seq: int) -> str:
    # The stored error of a refused follow-up starts with this; _replay_continue reads it.
    return f"the vendor refused turn {seq}, so it started nothing"


def _failed_followup_note(seq: int, refused: bool) -> str:
    if refused:
        return f"{_refused_note_start(seq)}; to continue, send after_turn {seq}"
    return (
        f"the outcome of turn {seq} is unknown: the vendor may have started and billed it, "
        "but the broker does not track it; check the vendor console, and to continue "
        f"anyway send after_turn {seq}"
    )


def _resume_max_output(settings: Settings, job: Job, previous: Turn, requested: int | None) -> int:
    """The max_output_tokens of a Google resume of ``requires_continuation``.

    Google asks for a max_output_tokens higher than the tokens generated so far (the
    Deferred tier page cited in providers/google.py). The count is read from the
    previous turn's usage as output plus thinking tokens: the rule does not say whether
    thinking counts, and counting it never sends a value the rule refuses. Without
    usage the count is unknown, and the previous turn's max_output_tokens, which bounds
    what it generated, takes its place. Without ``requested`` the broker doubles the
    previous turn's value within the cap, as before. The check applies to a requested
    value too.
    """
    cap = settings.max_output_tokens
    before = previous.max_output_tokens or job.max_output_tokens or cap
    usage = previous.usage
    generated = None if usage is None else usage.output_tokens + usage.thinking_tokens
    if generated is None:
        floor = before
        basis = (
            f"the previous turn's max_output_tokens {before}, because the vendor reported "
            "no token count for that turn"
        )
    else:
        floor = generated
        basis = f"the {generated} tokens the previous turn generated (output plus thinking)"
    if requested is not None:
        if requested <= floor:
            raise_cap = (
                f", which needs a higher BROKER_MAX_OUTPUT_TOKENS (now {cap})"
                if floor + 1 > cap
                else ""
            )
            raise HTTPException(
                422,
                f"cannot resume with max_output_tokens {requested}: Google needs a value "
                f"higher than {basis}; send at least {floor + 1}{raise_cap}",
            )
        return requested
    value = min(cap, before * 2)
    if value <= floor:
        raise HTTPException(
            409,
            f"cannot resume: Google needs a max_output_tokens higher than {basis}, and the "
            f"cap set by BROKER_MAX_OUTPUT_TOKENS is {cap}; raise BROKER_MAX_OUTPUT_TOKENS",
        )
    if generated is None:
        log.info(
            "resume without a token count for the previous turn: doubled its max_output_tokens",
            extra={"job_id": job.id, "max_output_tokens": value},
        )
    return value


async def _continue(
    job_id: str,
    body: ContinueJob,
    request: Request,
    response: Response,
    idempotency_key: str | None,
) -> dict[str, Any]:
    settings, store, providers, prices = _state(request)
    job = _load_job(store, job_id)
    digest = _continue_digest(body)
    # From here to the reservation below there is no await, so under the job's lock
    # the checks and the insert see the same job.
    # The retention purge skips every job whose lock is held or waited for
    # (JobLocks.is_busy), and continue_job counts as a user of the lock from before it
    # waits, so the purge on the event loop cannot remove this job while the request runs.
    # A purge outside that guard (Store.purge_finished called directly, or a second
    # process on the same database, which is not supported) still could; then the caller
    # gets the 404 of a purged job rather than a 500.
    last = store.latest_turn(job_id)
    if last is None:
        raise HTTPException(status_code=404, detail="job not found")
    if idempotency_key is not None:
        reserved = store.turn_by_idempotency_key(job_id, idempotency_key)
        if reserved is not None:
            return _replay_continue(
                store, prices, job, reserved, last, digest, response, _clock(request)
            )
    if body.after_turn != last.seq:
        raise HTTPException(
            409,
            f"after_turn {body.after_turn} is not the latest turn of this job: the latest "
            f"is turn {last.seq} ({last.state.value}); read the job, and send after_turn "
            f"{last.seq} to continue after it",
        )
    if last.state is JobState.SUBMITTING:
        # The latest turn has no outcome for its vendor create: the first turn while
        # POST /jobs waits for the vendor, or a follow-up whose interrupted create could
        # not be recorded. The vendor may have accepted it, so a turn after it would
        # chain on the same predecessor again and could bill twice.
        raise HTTPException(409, _still_submitting(last.seq))
    # The vendor chains on the newest turn it accepted; a failed attempt has no vendor id.
    previous = store.latest_vendor_turn(job_id)
    if job.state not in CONTINUABLE or previous is None or previous.vendor_id is None:
        raise HTTPException(409, f"cannot continue a job in state {job.state.value}")
    if job.tools_redacted:
        # Follow-ups resend the stored tools. After the version 7 sweep they lack the
        # removed credentials or carry the REDACTED placeholder, which must never reach
        # the vendor or a tool server as if it were a credential. Checked before the
        # reservation, so nothing is recorded or sent.
        raise HTTPException(
            409,
            "cannot continue this job: the broker rewrote its stored tool declarations when "
            "it upgraded the database (it removed credentials, or declarations nested too "
            "deep to keep), so a follow-up would not send the declarations the job started "
            "with; submit a new job",
        )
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
    if resume:
        max_output = _resume_max_output(settings, job, previous, body.max_output_tokens)
    else:
        max_output = _max_output(settings, body.max_output_tokens or job.max_output_tokens)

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
    # The reservation, written in one transaction before the vendor call: the new turn
    # in submitting with the caller's key, the turn it continues after and the request
    # digest. A stop during the call leaves it, and the startup sweep marks it failed
    # with a note on the job; a cancelled request marks it failed itself (below). Between
    # the vendor answer and the vendor_id write below there is no await.
    try:
        with store.transaction():
            turn = store.insert_turn(
                job_id,
                last.seq + 1,
                tier.target_hours,
                _clock(request),
                state=JobState.SUBMITTING,
                max_output_tokens=max_output,
                idempotency_key=idempotency_key,
                after_seq=last.seq,
                request_hash=digest,
            )
    except sqlite3.IntegrityError:
        raise HTTPException(status_code=404, detail="job not found") from None
    try:
        handle = await _vendor_create(provider.continue_(previous.vendor_id, turn_request))
    except ProviderError as exc:
        failed_at = _clock(request)
        if exc.vendor_id is not None:
            # Accepted under this id, answer unreadable: keep the id, poll for the status.
            with store.transaction():
                store.update_turn(turn.id, state=JobState.QUEUED, updated_at=failed_at)
                store.set_job_state(job_id, JobState.QUEUED, failed_at)
                _start_unparsed_turn(request, turn, exc.vendor_id, exc.message)
            return _continuation_view(
                store, prices, _load_job(store, job_id), turn, _clock(request)
            )
        # The job keeps its state. The failed attempt stays on record as its latest turn,
        # so a retry that still names the old after_turn gets 409: whether to continue
        # after an attempt the vendor may have started is the caller's decision.
        note = _failed_followup_note(turn.seq, _definite_refusal(exc))
        error = sanitise(f"{note}; vendor answer: {exc.message}")
        with store.transaction():
            store.update_turn(
                turn.id,
                state=JobState.FAILED,
                error=error,
                finished_at=failed_at,
                updated_at=failed_at,
                usage_basis=_refusal_basis(exc),
            )
            # With the turn: the purge goes by the job's updated_at, so an old completed
            # job cannot be purged with this fresh record right after the lock is free.
            store.set_job_error(job_id, error, failed_at)
        http_error = _vendor_http_error(exc)
        http_error.detail = f"{http_error.detail}; {note}"
        raise http_error from exc
    except BaseException as exc:
        # The request task was cancelled (the client went away, the server is stopping)
        # while the create was outstanding. Recorded here, synchronously and while the
        # lock is still held, before the cancellation goes on (no await, so the write
        # itself cannot be cancelled). Before, the lock was released with this turn in
        # submitting and the next continuation called the vendor again.
        _record_interrupted_followup(request, turn, exc)
        raise

    now = _clock(request)
    with store.transaction():
        store.update_turn(turn.id, state=JobState.QUEUED, updated_at=now)
        store.set_job_state(job_id, JobState.QUEUED, now)
        _start_turn(request, turn, provider, handle.vendor_id, handle.status)
    return _continuation_view(store, prices, _load_job(store, job_id), turn, _clock(request))


@router.get("/savings")
async def savings(request: Request, since: AwareDatetime | None = None) -> dict[str, Any]:
    _, store, _, prices = _state(request)
    start = since.timestamp() if since is not None else None
    # The ledger keeps one row per UTC day, so ``since`` counts from the start of its day.
    counted_from = _day_start(start) if start is not None else None
    # One query and the sums in a worker thread, off the event loop.
    totals, unconfirmed = await asyncio.to_thread(
        _savings_report, store, utc_day(start) if start is not None else None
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
            "counted but excluded from the money totals. Totals hold confirmed usage only: "
            "from a terminal vendor response whose outcome the vendor documents as billed, "
            "at the vendor tier the broker tier is priced at. A response that names another "
            "tier is unconfirmed on every tier. A tier without a discount (OpenAI soonest, "
            "Google standard) is also confirmed from a response that names no tier. Other "
            "turns are listed under unconfirmed, with their money apart: an OpenAI failed "
            "or cancelled response, a response without complete token counts (unpriced), "
            "or interim or partial usage. unknown_amount_turns counts the unconfirmed turns "
            "whose amount is unknown (no token counts or no price): the unconfirmed money "
            "sums the known amounts only, so it is a lower bound when that count is not "
            "zero. Outcomes the vendor documents as not billed count as unbilled turns at "
            "zero cost; turns recorded before version 1.3 are counted as 1.2 counted them, "
            "and those without token counts are not counted."
        ),
        "totals": totals,
        "unconfirmed": unconfirmed,
    }


def _day_start(ts: float) -> float:
    moment = datetime.fromtimestamp(ts, UTC)
    return datetime(moment.year, moment.month, moment.day, tzinfo=UTC).timestamp()


def _savings_report(
    store: Store, since_day: str | None
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Confirmed totals and unconfirmed counts from one read of the ledger."""
    entries = store.ledger_entries(since_day)
    return _sum_confirmed(entries), _sum_unconfirmed(entries)


def _savings_totals(store: Store, since_day: str | None) -> list[dict[str, Any]]:
    """Sum the savings ledger per provider and tier, over days and models."""
    return _sum_confirmed(store.ledger_entries(since_day))


def _sum_unconfirmed(entries: list[LedgerEntry]) -> list[dict[str, Any]]:
    """Per provider and tier: turns kept out of the totals, and their money apart.

    ``unconfirmed_turns``: usage from a nonterminal response (the turn ended without a
    final one), from a failure with some billed work of unknown amount, from an outcome
    whose billing the vendor does not document (OpenAI failed or cancelled), without
    complete token counts (no money), or at a vendor tier other than the one priced.
    Their costs are at the broker tier's prices and are not savings.
    ``unknown_amount_turns``: of those, the turns whose amount is unknown (no token
    counts, or no price); the money sums the known amounts only.
    ``unbilled_turns``: outcomes the vendor documents as not billed.
    """
    groups: dict[tuple[str, str], dict[str, Any]] = {}
    for entry in entries:
        if not entry.unconfirmed_turns and not entry.unbilled_turns:
            continue
        group = groups.setdefault(
            (entry.provider, entry.tier),
            {
                "unconfirmed": 0,
                "unknown": 0,
                "unbilled": 0,
                "standard": Decimal(0),
                "actual": Decimal(0),
            },
        )
        group["unconfirmed"] += entry.unconfirmed_turns
        group["unknown"] += entry.unknown_amount_turns
        group["unbilled"] += entry.unbilled_turns
        group["standard"] += entry.unconfirmed_standard_usd
        group["actual"] += entry.unconfirmed_actual_usd
    return [
        {
            "provider": provider_name,
            "tier": tier_name,
            "unconfirmed_turns": group["unconfirmed"],
            "unknown_amount_turns": group["unknown"],
            "unbilled_turns": group["unbilled"],
            "unconfirmed_standard_cost_usd": money(group["standard"]),
            "unconfirmed_tier_cost_usd": money(group["actual"]),
        }
        for (provider_name, tier_name), group in sorted(groups.items())
    ]


def _sum_confirmed(entries: list[LedgerEntry]) -> list[dict[str, Any]]:
    groups: dict[tuple[str, str], dict[str, Any]] = {}
    for entry in entries:
        if not entry.turns:
            # A bucket that holds only unconfirmed or unbilled turns (version 6 on).
            continue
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
