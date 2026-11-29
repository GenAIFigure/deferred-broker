"""Fake provider: no network, behaviour scripted by model name.

The vendor id encodes model, tier, turn kind and submit time, so a fetch can
derive the state from the id alone and the fake survives broker restarts.
Simulated time runs ``speed`` times faster than wall time.

Models:
    fake-ok           completes
    fake-fail         fails
    fake-tool         requires_action with one tool call; completes after tool results
    fake-expire       stays in_progress past its window, then fails (like Google over 24h)
    fake-incomplete   ends incomplete (max_output_tokens)
    fake-slow         completes at 1.5x its window, so it goes overdue first
    fake-cancel-race  completes; a cancel loses the race and returns completed
"""

from __future__ import annotations

import dataclasses
import secrets
import time
from collections.abc import Callable
from typing import Any

from deferred_broker.providers.base import (
    ProviderError,
    ToolCall,
    TurnHandle,
    TurnRequest,
    TurnStatus,
    Usage,
    check_option_keys,
)
from deferred_broker.states import JobState
from deferred_broker.tiers import FAKE_MODELS

QUEUED_FOR = 60.0  # simulated seconds before in_progress
RUN_FOR = 300.0  # simulated seconds until the scripted outcome
WINDOW_HOURS = {"soonest": 0.0, "2h": 2.0, "8h": 8.0, "standard": 0.0, "deferred": 24.0}

FAKE_USAGE = Usage(input_tokens=1000, cached_input_tokens=200, output_tokens=500)
FAKE_TOOL_USAGE = Usage(input_tokens=800, output_tokens=100)
FAKE_TOOL_CALL = ToolCall(call_id="call_fake_1", name="lookup", arguments='{"query": "otters"}')


class FakeProvider:
    name = "fake"
    tiers: tuple[str, ...] = tuple(WINDOW_HOURS)
    supports_followups = True

    def __init__(self, speed: float = 60.0, clock: Callable[[], float] = time.time) -> None:
        self.time_scale = speed
        self._clock = clock
        self._cancelled: set[str] = set()

    def check_vendor_options(self, options: dict[str, Any]) -> None:
        # Tools are accepted and ignored; the fake has no request fields to tune.
        check_option_keys(options, frozenset(), "fake vendor_options")

    def _new_id(self, request: TurnRequest, kind: str) -> str:
        if request.model not in FAKE_MODELS:
            raise ProviderError(f"unknown fake model {request.model!r}", status_code=400)
        if request.tier not in WINDOW_HOURS:
            raise ProviderError(f"unknown fake tier {request.tier!r}", status_code=400)
        millis = int(self._clock() * 1000)
        return f"fake:{request.model}:{request.tier}:{kind}:{millis}:{secrets.token_hex(4)}"

    async def submit(self, request: TurnRequest) -> TurnHandle:
        vendor_id = self._new_id(request, "first")
        return TurnHandle(vendor_id, TurnStatus(JobState.QUEUED, "queued"))

    async def continue_(self, previous_vendor_id: str, request: TurnRequest) -> TurnHandle:
        kind = "tool" if request.tool_results else "text"
        vendor_id = self._new_id(request, kind)
        return TurnHandle(vendor_id, TurnStatus(JobState.QUEUED, "queued"))

    async def fetch(self, vendor_id: str) -> TurnStatus:
        try:
            _, model, tier, kind, millis, _nonce = vendor_id.split(":")
            started = int(millis) / 1000
        except ValueError as exc:
            raise ProviderError("unknown fake id", status_code=404) from exc
        # Like a vendor response, every status names the tier that served it.
        status = self._scripted(vendor_id, model, tier, kind, started)
        return dataclasses.replace(status, vendor_tier=tier)

    def _scripted(
        self, vendor_id: str, model: str, tier: str, kind: str, started: float
    ) -> TurnStatus:
        if vendor_id in self._cancelled:
            return TurnStatus(JobState.CANCELLED, "cancelled")
        elapsed = (self._clock() - started) * self.time_scale
        window = (WINDOW_HOURS[tier] or 1.0) * 3600
        if elapsed < QUEUED_FOR:
            return TurnStatus(JobState.QUEUED, "queued")
        if model == "fake-expire":
            if elapsed < window + RUN_FOR:
                return TurnStatus(JobState.IN_PROGRESS, "in_progress")
            return TurnStatus(JobState.FAILED, "failed", error="fake: exceeded completion window")
        if model == "fake-slow":
            if elapsed < window * 1.5:
                return TurnStatus(JobState.IN_PROGRESS, "in_progress")
            return self._completed()
        if elapsed < RUN_FOR:
            return TurnStatus(JobState.IN_PROGRESS, "in_progress")
        if model == "fake-fail":
            return TurnStatus(JobState.FAILED, "failed", usage=None, error="fake: scripted failure")
        if model == "fake-incomplete":
            return TurnStatus(
                JobState.INCOMPLETE,
                "incomplete",
                output_text="fake partial out",
                usage=FAKE_USAGE,
                error="incomplete: max_output_tokens",
            )
        if model == "fake-tool" and kind != "tool":
            return TurnStatus(
                JobState.REQUIRES_ACTION,
                "requires_action",
                usage=FAKE_TOOL_USAGE,
                tool_calls=(FAKE_TOOL_CALL,),
            )
        return self._completed()

    @staticmethod
    def _completed() -> TurnStatus:
        return TurnStatus(
            JobState.COMPLETED, "completed", output_text="fake output", usage=FAKE_USAGE
        )

    async def cancel(self, vendor_id: str) -> TurnStatus:
        current = await self.fetch(vendor_id)
        if current.state not in (JobState.QUEUED, JobState.IN_PROGRESS):
            raise ProviderError(f"fake: cannot cancel in state {current.state}", status_code=409)
        if vendor_id.startswith("fake:fake-cancel-race:"):
            return dataclasses.replace(self._completed(), vendor_tier=current.vendor_tier)
        self._cancelled.add(vendor_id)
        return TurnStatus(JobState.CANCELLED, "cancelled", vendor_tier=current.vendor_tier)

    async def aclose(self) -> None:
        return None
