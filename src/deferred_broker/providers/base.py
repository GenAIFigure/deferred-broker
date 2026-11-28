"""Provider protocol and the normalised types every adapter returns."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

from deferred_broker.states import JobState


@dataclass(frozen=True)
class ToolCall:
    call_id: str
    name: str
    arguments: str  # JSON text, as the vendor sent it or serialised from an object


@dataclass(frozen=True)
class ToolResult:
    call_id: str
    output: str


@dataclass(frozen=True)
class Usage:
    """Token counts as the vendor reports them, mapped to billing classes.

    ``input_tokens`` is the total prompt count. ``cached_input_tokens`` and the
    cache write counts are treated as subsets of it (see pricing.py).
    ``thinking_tokens`` and ``tool_use_tokens`` are billed on top of input and
    output (Google). ``reasoning_tokens`` is informational only: OpenAI counts
    reasoning inside ``output_tokens``.
    """

    input_tokens: int = 0
    cached_input_tokens: int = 0
    cache_write_30m_tokens: int = 0
    cache_write_12h_tokens: int = 0
    output_tokens: int = 0
    reasoning_tokens: int = 0
    thinking_tokens: int = 0
    tool_use_tokens: int = 0

    def total(self) -> int:
        return self.input_tokens + self.output_tokens + self.thinking_tokens + self.tool_use_tokens


@dataclass(frozen=True)
class TurnStatus:
    state: JobState
    vendor_status: str
    output_text: str | None = None
    usage: Usage | None = None
    error: str | None = None
    tool_calls: tuple[ToolCall, ...] = ()
    continuation_token: str | None = None


@dataclass(frozen=True)
class TurnHandle:
    vendor_id: str
    status: TurnStatus


@dataclass(frozen=True)
class TurnRequest:
    model: str
    tier: str
    input: str | None = None
    instructions: str | None = None
    max_output_tokens: int | None = None
    tool_results: tuple[ToolResult, ...] = ()
    continuation_id: str | None = None  # OpenAI queue priority hint, one per job
    continuation_token: str | None = None  # Google resume of requires_continuation


class ProviderError(Exception):
    """A vendor call failed. ``message`` is already sanitised.

    ``status_code`` is the vendor HTTP status when there was one.
    ``outcome_unknown`` is true when a create request may have reached the
    vendor (timeout after send); such a request is never retried.
    """

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        outcome_unknown: bool = False,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.outcome_unknown = outcome_unknown


class Provider(Protocol):
    name: str
    tiers: tuple[str, ...]
    supports_followups: bool
    # Divides poll delays and overdue limits. 1.0 for real vendors.
    time_scale: float

    async def submit(self, request: TurnRequest) -> TurnHandle: ...

    async def fetch(self, vendor_id: str) -> TurnStatus: ...

    async def cancel(self, vendor_id: str) -> TurnStatus: ...

    async def continue_(self, previous_vendor_id: str, request: TurnRequest) -> TurnHandle: ...

    async def aclose(self) -> None: ...
