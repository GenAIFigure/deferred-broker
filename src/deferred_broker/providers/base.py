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

    def parts_fit(self) -> bool:
        """False when a part is larger than the total it is part of.

        Cached and cache-write tokens are parts of ``input_tokens``, and reasoning tokens
        of ``output_tokens``. Counts that break this contradict each other: no price can
        be derived from them, so they are never confirmed money.
        """
        written = self.cache_write_30m_tokens + self.cache_write_12h_tokens
        return (
            self.cached_input_tokens + written <= self.input_tokens
            and self.reasoning_tokens <= self.output_tokens
        )


# The largest token count accepted for one count of one turn. A count above a trillion
# tokens per turn is certainly malformed. The bound keeps the ledger's per-day token
# totals inside SQLite's signed 64-bit integers (about nine million turns at the maximum
# would be needed to leave that range, where SQLite would silently store a REAL), and a
# count above SQLite's range could not be written at all and would fail the transaction
# that records the vendor's answer. Decimal money stays exact at this size.
MAX_TOKEN_COUNT = 10**12


def token_count(value: Any) -> int | None:
    """A vendor token count as an int, or None when it is not a valid count.

    Valid: an integer from 0 to MAX_TOKEN_COUNT. A bool is not a count (JSON true and
    false are not numbers, although Python's bool is an int), nor is a float, even one
    without a fraction. Adapters call this on every count they map into Usage, so
    Usage itself never holds a count the ledger cannot add or price.
    """
    if type(value) is not int or not 0 <= value <= MAX_TOKEN_COUNT:
        return None
    return value


@dataclass(frozen=True)
class TurnStatus:
    state: JobState
    vendor_status: str
    output_text: str | None = None
    usage: Usage | None = None
    error: str | None = None
    tool_calls: tuple[ToolCall, ...] = ()
    continuation_token: str | None = None
    # The service tier the vendor names on its response, as the vendor writes it.
    vendor_tier: str | None = None
    # A refusal explanation from the model, kept apart from output_text.
    refusal: str | None = None
    # The adapter's own statement on billing of a final status (pricing.USAGE_UNBILLED,
    # USAGE_PARTIAL, USAGE_UNDOCUMENTED or USAGE_UNCOUNTED). None: the poller records
    # usage of a final status as billed (USAGE_FINAL), and a final status without usage
    # as uncounted.
    usage_basis: str | None = None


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
    ``vendor_id`` is set when a create answer carried a usable id but the rest of it
    could not be read: the vendor accepted the turn, only its first status is unknown,
    so the caller records the id and retrieves the status instead of failing the turn.
    ``oversized`` is true when the vendor's answer was larger than
    BROKER_VENDOR_MAX_RESPONSE_BYTES: asking again gives the same result until the
    operator raises the limit, so the poller keeps the turn instead of counting it
    towards failing it. ``response_limit`` is the limit that answer was read with.
    ``not_sent`` is true when the call failed before any HTTP request existed (for
    example the credentials could not be refreshed): the vendor cannot have seen or
    billed it, so a create that ends this way started nothing.
    """

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        outcome_unknown: bool = False,
        vendor_id: str | None = None,
        oversized: bool = False,
        response_limit: int | None = None,
        not_sent: bool = False,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.outcome_unknown = outcome_unknown
        self.vendor_id = vendor_id
        self.oversized = oversized
        self.response_limit = response_limit
        self.not_sent = not_sent


def handle_from_create(
    data: dict[str, Any], parse: Callable[[dict[str, Any]], TurnStatus]
) -> TurnHandle:
    """Turn a 2xx create answer into a handle.

    The vendor answered, so it may have started a billed turn. An answer without an
    id is reported as outcome unknown instead of leaving the turn in ``submitting``.
    An answer with an id whose other fields cannot be parsed raises ``ProviderError``
    with ``vendor_id`` set (and ``outcome_unknown``, for a caller that ignores the id),
    so the id is kept and the turn can be retrieved.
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
            f"({type(exc).__name__}); the vendor accepted the turn, its status is unknown",
            outcome_unknown=True,
            vendor_id=vendor_id,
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
