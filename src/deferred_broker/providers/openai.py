"""OpenAI Responses API adapter for background requests with completion windows.

Sources (checked 2026-11-28):
  https://developers.openai.com/api/docs/guides/background
  https://developers.openai.com/api/docs/api-reference/responses/create
  https://developers.openai.com/api/docs/api-reference/responses/get
  https://developers.openai.com/api/docs/api-reference/responses/cancel

Tools and vendor options (checked 2026-11-29):
  ``tools`` is passed through as the caller wrote it, in the Responses format
  (``{"type": "function", "name", "description", "parameters", "strict"}``), and sent
  again on every follow-up: the function calling guide's follow-up sample with
  ``previous_response_id`` passes ``tools`` again, and the guide says functions are
  "usually declared in the tools parameter of each API request".
  https://developers.openai.com/api/docs/guides/function-calling

  ``vendor_options`` keys, each a create body parameter in the reference
  (https://developers.openai.com/api/docs/api-reference/responses/create, served at
  https://developers.openai.com/api/reference/resources/responses/methods/create):
    tool_choice          "none", "auto", "required" or a tool object
    parallel_tool_calls  boolean, default true
    reasoning            Reasoning object, for reasoning models
    text                 ResponseTextConfig, for example ``format`` for Structured Outputs
    temperature          number 0 to 2, default 1
    top_p                number 0 to 1, default 1
  Every other key is refused, so the broker's own fields (model, input, background,
  store, service_tier, stream, background_options, previous_response_id,
  max_output_tokens, instructions) cannot be overridden.
"""

from __future__ import annotations

from typing import Any
from urllib.parse import quote

import httpx
from pydantic import SecretStr

from deferred_broker.logging import get_logger, sanitise
from deferred_broker.pricing import USAGE_UNCOUNTED, USAGE_UNDOCUMENTED
from deferred_broker.providers import http
from deferred_broker.providers.base import (
    ToolCall,
    TurnHandle,
    TurnRequest,
    TurnStatus,
    Usage,
    check_option_keys,
    handle_from_create,
    token_count,
)
from deferred_broker.states import JobState

log = get_logger(__name__)

DEFAULT_BASE_URL = "https://api.openai.com/v1"
WINDOW_TIERS = ("2h", "8h")
# Create fields a caller may add through vendor_options; see the module docstring.
VENDOR_OPTION_KEYS = frozenset(
    {"tool_choice", "parallel_tool_calls", "reasoning", "text", "temperature", "top_p"}
)

# Vendor status -> broker state. A completed response that contains function
# calls is reported as requires_action (see parse_response).
STATUS_MAP: dict[str, JobState] = {
    "queued": JobState.QUEUED,
    "in_progress": JobState.IN_PROGRESS,
    "completed": JobState.COMPLETED,
    "failed": JobState.FAILED,
    "cancelled": JobState.CANCELLED,
    "incomplete": JobState.INCOMPLETE,
}


def _optional_count(value: Any) -> int | None:
    """An optional count: absent or null is zero, anything else must be a valid count."""
    return 0 if value is None else token_count(value)


def _details(value: Any) -> dict[str, Any] | None:
    """A details object: absent or null is empty, anything but an object is malformed."""
    if value is None:
        return {}
    return value if isinstance(value, dict) else None


# Usage counts without which a turn's usage is unknown; see parse_usage.
REQUIRED_USAGE_KEYS = ("input_tokens", "output_tokens")
# Outcomes whose billing the vendor pages cited above do not document: their usage
# is kept and shown, but never counted as confirmed money.
UNDOCUMENTED_BILLING = frozenset({JobState.FAILED, JobState.CANCELLED})


def parse_usage(raw: Any) -> Usage | None:
    """The usage object as Usage, or None when it is absent or a count is unknown.

    A missing ``input_tokens`` or ``output_tokens`` is an unknown count, not zero. A
    count that is present but not a valid count (base.token_count: negative, above
    base.MAX_TOKEN_COUNT, a bool, a float or text), or a details object that is not
    an object, makes the whole usage unknown, never priced. Absent detail counts are
    zero. So do counts that contradict each other: parts above their total
    (``Usage.parts_fit``) or a TTL breakdown that disagrees with ``cache_write_tokens``.
    An empty TTL breakdown is treated as a missing one.
    """
    if not isinstance(raw, dict):
        return None
    required = [token_count(raw.get(key)) for key in REQUIRED_USAGE_KEYS]
    in_details = _details(raw.get("input_tokens_details"))
    out_details = _details(raw.get("output_tokens_details"))
    if in_details is None or out_details is None:
        return None
    ttl = in_details.get("cache_write_tokens_details")
    if ttl is not None and not isinstance(ttl, dict):
        return None
    optional = {
        "cached": in_details.get("cached_tokens"),
        "writes": in_details.get("cache_write_tokens"),
        "reasoning": out_details.get("reasoning_tokens"),
        "ttl_30m": None if ttl is None else ttl.get("ttl_30m_tokens"),
        "ttl_12h": None if ttl is None else ttl.get("ttl_12h_tokens"),
    }
    counts: dict[str, int] = {}
    for name, value in optional.items():
        count = _optional_count(value)
        if count is None:
            return None
        counts[name] = count
    input_tokens, output_tokens = required
    if input_tokens is None or output_tokens is None:
        return None
    # A breakdown names at least one TTL count; an empty one ({} or only nulls) says
    # nothing and is treated as missing.
    split_given = ttl is not None and any(
        ttl.get(key) is not None for key in ("ttl_30m_tokens", "ttl_12h_tokens")
    )
    if not split_given:
        # Unverified: cache writes without a TTL breakdown are priced as 30-minute writes.
        write_30m, write_12h = counts["writes"], 0
    else:
        write_30m, write_12h = counts["ttl_30m"], counts["ttl_12h"]
        # The breakdown splits cache_write_tokens: when both are given they must agree.
        if in_details.get("cache_write_tokens") is not None and (
            write_30m + write_12h != counts["writes"]
        ):
            return None
    usage = Usage(
        input_tokens=input_tokens,
        cached_input_tokens=counts["cached"],
        cache_write_30m_tokens=write_30m,
        cache_write_12h_tokens=write_12h,
        output_tokens=output_tokens,
        reasoning_tokens=counts["reasoning"],
    )
    # Parts above their total (cached plus cache writes above input, reasoning above
    # output) contradict each other: unknown, never priced.
    return usage if usage.parts_fit() else None


def parse_response(data: dict[str, Any]) -> TurnStatus:
    status = str(data.get("status"))
    state = STATUS_MAP.get(status)
    if state is None:
        log.warning("unknown OpenAI status, treated as in_progress", extra={"status": status})
        state = JobState.IN_PROGRESS

    texts: list[str] = []
    refusals: list[str] = []
    calls: list[ToolCall] = []
    for item in data.get("output") or []:
        if not isinstance(item, dict):
            continue
        if item.get("type") == "message":
            # Message content is ResponseOutputText or ResponseOutputRefusal
            # ({"type": "refusal", "refusal": "..."}), Responses create reference,
            # checked 2026-11-29.
            for part in item.get("content") or []:
                if isinstance(part, dict) and part.get("type") == "output_text":
                    texts.append(str(part.get("text", "")))
                elif isinstance(part, dict) and part.get("type") == "refusal":
                    refusals.append(str(part.get("refusal", "")))
        elif item.get("type") == "function_call":
            calls.append(
                ToolCall(
                    call_id=str(item.get("call_id", "")),
                    name=str(item.get("name", "")),
                    arguments=str(item.get("arguments", "")),
                )
            )
    if state is JobState.COMPLETED and calls:
        state = JobState.REQUIRES_ACTION

    error: str | None = None
    err = data.get("error")
    if isinstance(err, dict):
        error = ": ".join(str(p) for p in (err.get("code"), err.get("message")) if p)
    details = data.get("incomplete_details")
    if error is None and isinstance(details, dict) and details.get("reason"):
        error = f"incomplete: {details['reason']}"

    # The response names the tier that served it, which "may be different from the
    # value set in the parameter" (Responses create reference, checked 2026-11-29).
    tier = data.get("service_tier")
    usage = parse_usage(data.get("usage"))
    basis: str | None = None
    if usage is None and isinstance(data.get("usage"), dict):
        # A usage object without a required count: the token counts are unknown.
        basis = USAGE_UNCOUNTED
    elif usage is not None and state in UNDOCUMENTED_BILLING:
        # Whether a failed or cancelled response is billed for the usage it reports is
        # not documented, so its money stays apart from the confirmed totals.
        basis = USAGE_UNDOCUMENTED
    return TurnStatus(
        state=state,
        vendor_status=status,
        output_text="".join(texts) if texts else None,
        usage=usage,
        error=sanitise(error),
        tool_calls=tuple(calls),
        vendor_tier=tier if isinstance(tier, str) and tier else None,
        refusal="".join(refusals) if refusals else None,
        usage_basis=basis,
    )


def build_body(request: TurnRequest, previous_response_id: str | None = None) -> dict[str, Any]:
    if request.tool_results and request.input is not None:
        raise ValueError("send either input or tool results, not both")
    body: dict[str, Any] = {
        "model": request.model,
        "background": True,
        "store": True,  # follow-ups and retrieval need the stored response
        "service_tier": "default",  # windows require Standard processing
    }
    if request.tool_results:
        body["input"] = [
            {"type": "function_call_output", "call_id": r.call_id, "output": r.output}
            for r in request.tool_results
        ]
    else:
        body["input"] = request.input or ""
    if request.instructions:
        # Create field; with previous_response_id the earlier instructions are not carried
        # over, so they are sent on every turn.
        body["instructions"] = request.instructions
    if request.max_output_tokens is not None:
        body["max_output_tokens"] = request.max_output_tokens
    if request.tier in WINDOW_TIERS:
        options: dict[str, Any] = {"completion_window": request.tier}
        if request.continuation_id:
            options["continuation_id"] = request.continuation_id
        body["background_options"] = options
    if previous_response_id:
        body["previous_response_id"] = previous_response_id
    if request.tools:
        body["tools"] = list(request.tools)
    for key, value in request.vendor_options.items():
        # Allowlisted at submit; setdefault keeps the broker's fields in any case.
        body.setdefault(key, value)
    return body


def check_vendor_options(options: dict[str, Any]) -> None:
    check_option_keys(options, VENDOR_OPTION_KEYS, "openai vendor_options")


class OpenAIProvider:
    name = "openai"
    tiers: tuple[str, ...] = ("soonest", "2h", "8h")
    supports_followups = True
    time_scale = 1.0

    def __init__(
        self,
        api_key: SecretStr,
        *,
        base_url: str = DEFAULT_BASE_URL,
        client: httpx.AsyncClient | None = None,
        max_response_bytes: int = http.DEFAULT_MAX_RESPONSE_BYTES,
    ) -> None:
        # base_url is a constructor argument for tests only, never read from the environment.
        self._key = api_key
        self._base = base_url.rstrip("/")
        self._client = client or http.new_client()
        self._max_bytes = max_response_bytes

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self._key.get_secret_value()}"}

    def check_vendor_options(self, options: dict[str, Any]) -> None:
        check_vendor_options(options)

    async def submit(self, request: TurnRequest) -> TurnHandle:
        data = await http.create(
            self._client,
            f"{self._base}/responses",
            build_body(request),
            self._headers(),
            max_bytes=self._max_bytes,
        )
        return handle_from_create(data, parse_response)

    async def continue_(self, previous_vendor_id: str, request: TurnRequest) -> TurnHandle:
        body = build_body(request, previous_response_id=previous_vendor_id)
        data = await http.create(
            self._client,
            f"{self._base}/responses",
            body,
            self._headers(),
            max_bytes=self._max_bytes,
        )
        return handle_from_create(data, parse_response)

    async def fetch(self, vendor_id: str) -> TurnStatus:
        data = await http.get(
            self._client,
            f"{self._base}/responses/{quote(vendor_id, safe='')}",
            self._headers(),
            max_bytes=self._max_bytes,
        )
        return parse_response(data)

    async def cancel(self, vendor_id: str) -> TurnStatus:
        # Unverified: which statuses can be cancelled; the broker forwards only for
        # queued and in_progress and maps a vendor 4xx to 409.
        url = f"{self._base}/responses/{quote(vendor_id, safe='')}/cancel"
        data = await http.post(
            self._client, url, self._headers(), "cancel", max_bytes=self._max_bytes
        )
        return parse_response(data)

    async def aclose(self) -> None:
        await self._client.aclose()
