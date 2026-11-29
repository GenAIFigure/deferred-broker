"""Provider protocol and the normalised types every adapter returns."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Protocol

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
    # Tool declarations in the vendor's own format, sent on every turn of the job.
    tools: tuple[dict[str, Any], ...] = ()
    # Extra request fields, already checked against the adapter's allowlist.
    vendor_options: dict[str, Any] = field(default_factory=dict)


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


def handle_from_create(
    data: dict[str, Any], parse: Callable[[dict[str, Any]], TurnStatus]
) -> TurnHandle:
    """Turn a 2xx create answer into a handle.

    The vendor answered, so it may have started a billed turn. An answer without an
    id, or one that cannot be parsed, is reported as outcome unknown instead of
    leaving the turn in ``submitting``.
    """
    vendor_id = data.get("id")
    if not isinstance(vendor_id, str) or not vendor_id:
        raise ProviderError(
            "create answered without an id; outcome unknown, check the vendor console",
            outcome_unknown=True,
        )
    try:
        status = parse(data)
    except Exception as exc:
        raise ProviderError(
            f"create answer for vendor id {vendor_id} could not be parsed "
            f"({type(exc).__name__}); outcome unknown, check the vendor console",
            outcome_unknown=True,
        ) from exc
    return TurnHandle(vendor_id, status)


def check_option_keys(options: dict[str, Any], allowed: frozenset[str], where: str) -> None:
    """Raise ``ValueError`` naming the allowed keys when ``options`` has any other key."""
    unknown = sorted(set(options) - allowed)
    if unknown:
        names = ", ".join(sorted(allowed)) or "none"
        raise ValueError(f"{where} does not accept {', '.join(unknown)}; allowed: {names}")


class Provider(Protocol):
    name: str
    tiers: tuple[str, ...]
    supports_followups: bool
    # Divides poll delays and overdue limits. 1.0 for real vendors.
    time_scale: float

    def check_vendor_options(self, options: dict[str, Any]) -> None:
        """Raise ``ValueError`` when ``options`` holds a key outside the allowlist."""
        ...

    async def submit(self, request: TurnRequest) -> TurnHandle: ...

    async def fetch(self, vendor_id: str) -> TurnStatus: ...

    async def cancel(self, vendor_id: str) -> TurnStatus: ...

    async def continue_(self, previous_vendor_id: str, request: TurnRequest) -> TurnHandle: ...

    async def aclose(self) -> None: ...
