"""HTTP routes and request schemas."""

from __future__ import annotations

import secrets
from collections.abc import Callable
from dataclasses import asdict
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Literal

from fastapi import APIRouter, Depends, Header, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator

from deferred_broker.auth import check_bearer
from deferred_broker.config import Settings
from deferred_broker.logging import sanitise
from deferred_broker.poller import JobLocks, Poller
from deferred_broker.pricing import PriceTable, money
from deferred_broker.providers.base import Provider, ProviderError, ToolResult, TurnRequest
from deferred_broker.ssrf import Resolver, WebhookURLError, validate_url
from deferred_broker.states import CANCELLABLE, CONTINUABLE, JobState
from deferred_broker.store import Job, Store, Turn
from deferred_broker.tiers import NoTierFits, choose, estimate_tokens, find_tier

ProviderName = Literal["openai", "google", "fake"]
IDEMPOTENCY_KEY_MAX = 255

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
    if exc.status_code in (400, 404, 422):
        return HTTPException(status_code=422, detail=f"vendor rejected the request: {exc.message}")
    return HTTPException(status_code=502, detail=exc.message)


def _max_output(settings: Settings, requested: int | None) -> int:
    cap = settings.max_output_tokens
    return cap if requested is None else min(requested, cap)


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


def job_view(store: Store, prices: PriceTable, job: Job) -> dict[str, Any]:
    turns = store.turns_for_job(job.id)
    deliveries = store.deliveries_for_job(job.id)
    return {
        "id": job.id,
        "provider": job.provider,
        "model": job.model,
        "tier": job.tier,
        "state": job.state.value,
        "overdue": bool(turns and turns[-1].overdue),
        "decision": job.decision_reason,
        "estimated": job.estimate,
        "deadline": iso(job.deadline),
        "worst_case_finish": iso(job.worst_case_finish),
        "turns_expected": job.turns_expected,
        "max_output_tokens": job.max_output_tokens,
        "metadata": job.metadata,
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


def _load_job(store: Store, job_id: str) -> Job:
    job = store.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="job not found")
    return job


# Routes


@public.get("/health")
async def health(request: Request) -> JSONResponse:
    ok = request.app.state.store.ping()
    return JSONResponse(
        {"status": "ok" if ok else "degraded", "db": "ok" if ok else "unreachable"},
        status_code=200 if ok else 503,
    )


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
            return job_view(store, prices, existing)

    if body.provider == "auto":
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
    )
    # Recorded before the vendor call, so a stop during the call leaves a trace.
    # No await between the key lookup above and this insert, so a key is used once.
    if idempotency_key is not None:
        existing = store.get_job_by_idempotency_key(idempotency_key)
        if existing is not None:
            response.status_code = 200
            return job_view(store, prices, existing)
    store.insert_job(job)
    turn = store.insert_turn(
        job_id,
        1,
        decision.tier.target_hours,
        now,
        state=JobState.SUBMITTING,
        max_output_tokens=max_output,
    )
    try:
        handle = await provider.submit(turn_request)
    except ProviderError as exc:
        failed_at = _clock(request)
        error = sanitise(exc.message)
        store.update_turn(
            turn.id,
            state=JobState.FAILED,
            error=error,
            finished_at=failed_at,
            updated_at=failed_at,
        )
        store.set_job_state(job_id, JobState.FAILED, failed_at, error)
        raise _vendor_http_error(exc) from exc

    store.update_turn(turn.id, state=JobState.QUEUED)
    store.set_job_state(job_id, JobState.QUEUED, _clock(request))
    _start_turn(request, turn, provider, handle.vendor_id, handle.status)
    return job_view(store, prices, _load_job(store, job_id))


def _start_turn(
    request: Request, turn: Turn, provider: Provider, vendor_id: str, status: Any
) -> None:
    store: Store = request.app.state.store
    poller: Poller = request.app.state.poller
    store.update_turn(turn.id, vendor_id=vendor_id, vendor_status=status.vendor_status)
    fresh = store.get_turn(turn.id)
    assert fresh is not None
    poller.schedule(fresh, provider)
    fresh = store.get_turn(turn.id)
    assert fresh is not None
    poller.apply(fresh, status)


@router.get("/jobs/{job_id}")
async def get_job(job_id: str, request: Request) -> dict[str, Any]:
    _, store, _, prices = _state(request)
    return job_view(store, prices, _load_job(store, job_id))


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
        status = await provider.cancel(turn.vendor_id)
    except ProviderError as exc:
        if exc.status_code is not None and 400 <= exc.status_code < 500:
            raise HTTPException(409, f"vendor refused the cancel: {exc.message}") from exc
        raise HTTPException(502, exc.message) from exc
    poller: Poller = request.app.state.poller
    fresh = store.get_turn(turn.id)
    if fresh is None or fresh.state not in CANCELLABLE:
        # The poller recorded an outcome while the cancel was in flight.
        return job_view(store, prices, _load_job(store, job_id))
    if status.state in (JobState.QUEUED, JobState.IN_PROGRESS):
        # Accepted but not final yet: the poller follows it to the outcome.
        store.update_turn(turn.id, state=JobState.CANCELLING, updated_at=_clock(request))
        store.set_job_state(job_id, JobState.CANCELLING, _clock(request))
        poller.schedule(fresh, provider)
    else:
        poller.apply(fresh, status)
    return job_view(store, prices, _load_job(store, job_id))


@router.post("/jobs/{job_id}/continue", status_code=202)
async def continue_job(job_id: str, body: ContinueJob, request: Request) -> dict[str, Any]:
    _load_job(request.app.state.store, job_id)
    # Serialised per job: a second continue waits, then sees the new state and gets 409.
    async with _locks(request).hold(job_id):
        return await _continue(job_id, body, request)


async def _continue(job_id: str, body: ContinueJob, request: Request) -> dict[str, Any]:
    settings, store, providers, prices = _state(request)
    job = _load_job(store, job_id)
    previous = store.latest_turn(job_id)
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
    )
    try:
        handle = await provider.continue_(previous.vendor_id, turn_request)
    except ProviderError as exc:
        raise _vendor_http_error(exc) from exc

    now = _clock(request)
    store.set_job_state(job_id, JobState.QUEUED, now)
    turn = store.insert_turn(
        job_id, previous.seq + 1, tier.target_hours, now, max_output_tokens=max_output
    )
    _start_turn(request, turn, provider, handle.vendor_id, handle.status)
    return job_view(store, prices, _load_job(store, job_id))


@router.get("/savings")
async def savings(request: Request, since: AwareDatetime | None = None) -> dict[str, Any]:
    _, store, _, prices = _state(request)
    start = since.timestamp() if since is not None else 0.0
    groups: dict[tuple[str, str], dict[str, Any]] = {}
    for job, turn in store.billed_turns_since(start):
        assert turn.usage is not None and turn.finished_at is not None
        key = (job.provider, job.tier)
        group = groups.setdefault(
            key,
            {
                "jobs": set(),
                "turns": 0,
                "unpriced_turns": 0,
                "tokens": dict.fromkeys(
                    ("input", "cached_input", "output", "thinking", "tool_use"), 0
                ),
                "standard": Decimal(0),
                "actual": Decimal(0),
            },
        )
        group["jobs"].add(job.id)
        group["turns"] += 1
        u = turn.usage
        tokens = group["tokens"]
        tokens["input"] += u.input_tokens
        tokens["cached_input"] += u.cached_input_tokens
        tokens["output"] += u.output_tokens
        tokens["thinking"] += u.thinking_tokens
        tokens["tool_use"] += u.tool_use_tokens
        cost = prices.cost(job.provider, job.model, job.tier, u, turn.finished_at)
        if cost.standard_usd is None or cost.tier_usd is None:
            group["unpriced_turns"] += 1
            continue
        group["standard"] += cost.standard_usd
        group["actual"] += cost.tier_usd

    totals = []
    for (provider_name, tier_name), group in sorted(groups.items()):
        totals.append(
            {
                "provider": provider_name,
                "tier": tier_name,
                "jobs": len(group["jobs"]),
                "turns": group["turns"],
                "unpriced_turns": group["unpriced_turns"],
                "tokens": group["tokens"],
                "standard_cost_usd": money(group["standard"]),
                "actual_cost_usd": money(group["actual"]),
                "savings_usd": money(group["standard"] - group["actual"]),
            }
        )
    return {
        "since": iso(start) if since is not None else None,
        "price_table_date": prices.version,
        "note": (
            "List-price savings computed from vendor usage and the repository price table, "
            "not from invoices. Unpriced turns are counted but excluded from the money totals."
        ),
        "totals": totals,
    }
