"""Google Interactions API adapter for the Deferred tier (global endpoint only).

Tested against the documented samples only; no live Google call was made.

Sources (checked 2026-11-28):
  https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/deferred-tier
  https://docs.cloud.google.com/gemini-enterprise-agent-platform/reference/models/interactions-api
  https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/capabilities/interactions/developer-guide

Tools and vendor options (checked 2026-11-29 on the Interactions API reference,
https://docs.cloud.google.com/gemini-enterprise-agent-platform/reference/models/interactions-api):
  ``tools`` (top level, "array (Tool)") is passed through as the caller wrote it, in the
  Interactions format (``{"type": "function", "name", "description", "parameters"}``,
  as in the developer guide's function calling sample). Tools, ``system_instruction``
  and ``generation_config`` are sent again on every turn: the Deferred page says
  turn-scoped fields "don't carry over automatically".

  ``vendor_options`` keys:
    response_format    top-level create field, JSON schema for the response
    generation_config  object; only these keys, merged with the broker's
                       ``max_output_tokens`` (the broker's value wins):
      temperature, top_p, seed, stop_sequences, thinking_level ("minimal", "low",
      "medium", "high"), thinking_summaries ("auto", "none"), tool_choice
      (ToolChoiceConfig or ToolChoiceType; the reference lists it inside
      GenerationConfig, not at the top level)
  Every other key is refused, so the broker's own fields (model, input, background,
  store, service_tier, stream, previous_interaction_id, continuation_token,
  system_instruction, generation_config.max_output_tokens) cannot be overridden.
"""

from __future__ import annotations

import asyncio
import importlib
import json
from typing import Any, Protocol
from urllib.parse import quote

import httpx
from pydantic import SecretStr

from deferred_broker.logging import get_logger, sanitise
from deferred_broker.pricing import (
    EXPECTED_VENDOR_TIER,
    USAGE_PARTIAL,
    USAGE_UNBILLED,
    USAGE_UNCOUNTED,
    USAGE_UNDOCUMENTED,
)
from deferred_broker.providers import http
from deferred_broker.providers.base import (
    ProviderError,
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

DEFAULT_BASE_URL = "https://aiplatform.googleapis.com/v1"
# Unverified: the OAuth scope; the docs show `gcloud auth print-access-token`, which uses it.
ADC_SCOPES = ["https://www.googleapis.com/auth/cloud-platform"]

# Create fields a caller may add through vendor_options; see the module docstring.
VENDOR_OPTION_KEYS = frozenset({"generation_config", "response_format"})
GENERATION_CONFIG_KEYS = frozenset(
    {
        "temperature",
        "top_p",
        "seed",
        "stop_sequences",
        "thinking_level",
        "thinking_summaries",
        "tool_choice",
    }
)

STATUS_MAP: dict[str, JobState] = {
    "queued": JobState.QUEUED,
    "in_progress": JobState.IN_PROGRESS,
    "requires_action": JobState.REQUIRES_ACTION,
    "requires_continuation": JobState.REQUIRES_CONTINUATION,
    "completed": JobState.COMPLETED,
    "incomplete": JobState.INCOMPLETE,
    "failed": JobState.FAILED,  # includes turns over the 24-hour window
    "cancelled": JobState.CANCELLED,
}


class TokenSource(Protocol):
    async def token(self) -> str: ...


# Raised before any request exists, so the vendor cannot have seen or billed anything.
NOT_SENT = "nothing was sent to the vendor"


class StaticToken:
    def __init__(self, token: SecretStr) -> None:
        self._token = token

    async def token(self) -> str:
        value = self._token.get_secret_value()
        # A header value with spaces or control characters would fail inside httpx,
        # where it reads like a send error with an unknown outcome.
        if not value or not all("!" <= c <= "~" for c in value):
            raise ProviderError(
                "GOOGLE_ACCESS_TOKEN is not a usable bearer token (empty, or holds spaces, "
                f"control or non-ASCII characters); {NOT_SENT}",
                not_sent=True,
            )
        return value


class AdcToken:
    """Application Default Credentials through the optional google-auth package."""

    def __init__(self) -> None:
        try:
            auth = importlib.import_module("google.auth")
            self._transport = importlib.import_module("google.auth.transport.requests")
        except ImportError as exc:
            raise RuntimeError(
                "BROKER_GOOGLE_ADC=true needs the 'google' extra (google-auth)"
            ) from exc
        credentials, _project = auth.default(scopes=ADC_SCOPES)
        self._credentials: Any = credentials
        self._lock = asyncio.Lock()

    async def token(self) -> str:
        # The wait for the lock and the refresh come before any request exists: a create
        # cancelled here sent nothing (http.nothing_sent_yet).
        with http.nothing_sent_yet():
            async with self._lock:
                if not self._credentials.valid:
                    request = self._transport.Request()
                    try:
                        await asyncio.to_thread(self._credentials.refresh, request)
                    except Exception as exc:
                        # Only the type: google-auth messages can quote credential details.
                        raise ProviderError(
                            f"Google ADC token refresh failed ({type(exc).__name__}); {NOT_SENT}",
                            not_sent=True,
                        ) from exc
                token = self._credentials.token
                if not token:
                    raise ProviderError(
                        f"Google ADC returned no access token; {NOT_SENT}", not_sent=True
                    )
                return str(token)


# Usage counts without which a turn's usage is unknown; see parse_usage.
REQUIRED_USAGE_KEYS = ("total_input_tokens", "total_output_tokens")


# Counts that may be absent: an absent (or null) one is zero, see parse_usage.
OPTIONAL_USAGE_KEYS = ("total_cached_tokens", "total_thought_tokens", "total_tool_use_tokens")


def parse_usage(raw: Any) -> Usage | None:
    """The usage object as Usage, or None when it is absent or a count is unknown.

    ``total_input_tokens`` and ``total_output_tokens`` are required: a missing one is
    an unknown count, not zero, so the turn has no usage (unpriced, and the resume
    check falls back to the previous turn's max_output_tokens). Unverified: a missing
    cached, thought or tool-use count is zero; the documented samples leave these
    counts out when nothing was spent on them. Any count that is present but not a
    valid count (base.token_count: negative, above base.MAX_TOKEN_COUNT, a bool, a
    float or text) makes the whole usage unknown, never priced.
    """
    if not isinstance(raw, dict):
        return None
    counts: dict[str, int] = {}
    for key in REQUIRED_USAGE_KEYS:
        count = token_count(raw.get(key))
        if count is None:
            return None
        counts[key] = count
    for key in OPTIONAL_USAGE_KEYS:
        value = raw.get(key)
        count = 0 if value is None else token_count(value)
        if count is None:
            return None
        counts[key] = count
    # Unverified: total_cached_tokens is a subset of total_input_tokens.
    usage = Usage(
        input_tokens=counts["total_input_tokens"],
        cached_input_tokens=counts["total_cached_tokens"],
        output_tokens=counts["total_output_tokens"],
        thinking_tokens=counts["total_thought_tokens"],
        tool_use_tokens=counts["total_tool_use_tokens"],
    )
    # More cached tokens than input tokens contradicts that: unknown, never priced.
    return usage if usage.parts_fit() else None


def _error_text(data: dict[str, Any]) -> str | None:
    # The reference documents `errors` (array); the Deferred page uses `error`. Accept both.
    entries: list[Any] = []
    if isinstance(data.get("error"), dict):
        entries.append(data["error"])
    if isinstance(data.get("errors"), list):
        entries.extend(data["errors"])
    texts = [
        ": ".join(str(p) for p in (e.get("code"), e.get("message")) if p)
        for e in entries
        if isinstance(e, dict)
    ]
    texts = [t for t in texts if t]
    return "; ".join(texts) if texts else None


def parse_interaction(data: dict[str, Any]) -> TurnStatus:
    status = str(data.get("status"))
    state = STATUS_MAP.get(status)
    if state is None:
        log.warning("unknown Google status, treated as in_progress", extra={"status": status})
        state = JobState.IN_PROGRESS

    texts: list[str] = []
    calls: list[ToolCall] = []
    worked = False  # the interaction shows a model output or call step
    for step in data.get("steps") or []:
        if not isinstance(step, dict):
            continue
        if step.get("type") in ("model_output", "function_call"):
            worked = True
        if step.get("type") == "model_output":
            for part in step.get("content") or []:
                if isinstance(part, dict) and part.get("type") == "text":
                    texts.append(str(part.get("text", "")))
        elif step.get("type") == "function_call":
            args = step.get("arguments")
            calls.append(
                ToolCall(
                    call_id=str(step.get("id", "")),
                    name=str(step.get("name", "")),
                    arguments=args if isinstance(args, str) else json.dumps(args),
                )
            )

    # Unverified: where the continuation token sits on a requires_continuation interaction.
    token = data.get("continuation_token")
    tier = data.get("service_tier")
    vendor_tier = tier if isinstance(tier, str) and tier else None
    # Deferred billing (checked 2026-11-29): "Single-call turns that end as failed ...
    # aren't billed", while in a multi-step tool loop "completed model calls before a
    # failure are billed, but the failed call isn't". The response does not say how many
    # calls ran. Unverified: a failed interaction without model output or call steps is
    # read as a single failed call (unbilled); with such steps some billed work ran
    # before the failure and its amount is unknown (partial).
    # Both rules are on the Deferred page only, so they apply only when the response
    # names the Deferred tier. Any other failure (Standard, another value, or no tier),
    # with or without steps, has no documented billing: never reported as free nor as
    # partly billed, but undocumented with usage and uncounted without. Cancel billing
    # is not documented on any tier either.
    basis: str | None = None
    usage = parse_usage(data.get("usage"))
    raw_usage = isinstance(data.get("usage"), dict)
    deferred = vendor_tier == EXPECTED_VENDOR_TIER[("google", "deferred")]
    if state is JobState.FAILED and deferred:
        basis = USAGE_PARTIAL if worked else USAGE_UNBILLED
    elif state in (JobState.FAILED, JobState.CANCELLED) and usage is not None:
        basis = USAGE_UNDOCUMENTED
    elif state is JobState.FAILED or (usage is None and raw_usage):
        # No usage, or a usage object without a valid required count: billed work of
        # unknown size, or none; the counts are unknown either way.
        basis = USAGE_UNCOUNTED
    return TurnStatus(
        state=state,
        vendor_status=status,
        output_text="".join(texts) if texts else None,
        usage=usage,
        error=sanitise(_error_text(data)),
        tool_calls=tuple(calls),
        continuation_token=str(token) if token else None,
        vendor_tier=vendor_tier,
        usage_basis=basis,
    )


def build_body(request: TurnRequest, previous_interaction_id: str | None = None) -> dict[str, Any]:
    if request.tool_results and request.input is not None:
        raise ValueError("send either input or tool results, not both")
    body: dict[str, Any] = {"model": request.model, "background": True, "store": True}
    if request.tier == "deferred":
        body["service_tier"] = "deferred"
    # Unverified: the standard tier sends background=true without service_tier.
    if request.tool_results:
        body["input"] = [
            {"type": "function_result", "call_id": r.call_id, "result": r.output}
            for r in request.tool_results
        ]
    elif request.input is not None:
        body["input"] = request.input
    elif request.continuation_token is None:
        body["input"] = ""
    if request.continuation_token is not None:
        body["continuation_token"] = request.continuation_token
    if request.instructions:
        # The reference types system_instruction as a string (checked 2026-11-29).
        body["system_instruction"] = request.instructions
    options = dict(request.vendor_options)
    generation: dict[str, Any] = dict(options.pop("generation_config", None) or {})
    if request.max_output_tokens is not None:
        # The reference lists max_output_tokens inside GenerationConfig (checked 2026-11-29).
        generation["max_output_tokens"] = request.max_output_tokens
    if generation:
        body["generation_config"] = generation
    if previous_interaction_id:
        body["previous_interaction_id"] = previous_interaction_id
    if request.tools:
        body["tools"] = list(request.tools)
    for key, value in options.items():
        # Allowlisted at submit; setdefault keeps the broker's fields in any case.
        body.setdefault(key, value)
    return body


def check_vendor_options(options: dict[str, Any]) -> None:
    check_option_keys(options, VENDOR_OPTION_KEYS, "google vendor_options")
    generation = options.get("generation_config")
    if generation is None:
        return
    if not isinstance(generation, dict):
        raise ValueError("google vendor_options generation_config must be an object")
    check_option_keys(generation, GENERATION_CONFIG_KEYS, "google vendor_options generation_config")


class GoogleProvider:
    name = "google"
    tiers: tuple[str, ...] = ("standard", "deferred")
    supports_followups = True
    time_scale = 1.0

    def __init__(
        self,
        project_id: str,
        tokens: TokenSource,
        *,
        base_url: str = DEFAULT_BASE_URL,
        client: httpx.AsyncClient | None = None,
        max_response_bytes: int = http.DEFAULT_MAX_RESPONSE_BYTES,
    ) -> None:
        # base_url is a constructor argument for tests only, never read from the environment.
        project = quote(project_id, safe="")
        self._root = f"{base_url.rstrip('/')}/projects/{project}/locations/global/interactions"
        self._tokens = tokens
        self._client = client or http.new_client()
        self._max_bytes = max_response_bytes

    async def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {await self._tokens.token()}"}

    def _url(self, vendor_id: str, suffix: str = "") -> str:
        return f"{self._root}/{quote(vendor_id, safe='')}{suffix}"

    def check_vendor_options(self, options: dict[str, Any]) -> None:
        check_vendor_options(options)

    async def submit(self, request: TurnRequest) -> TurnHandle:
        data = await http.create(
            self._client,
            self._root,
            build_body(request),
            await self._headers(),
            max_bytes=self._max_bytes,
        )
        return handle_from_create(data, parse_interaction)

    async def continue_(self, previous_vendor_id: str, request: TurnRequest) -> TurnHandle:
        body = build_body(request, previous_interaction_id=previous_vendor_id)
        data = await http.create(
            self._client, self._root, body, await self._headers(), max_bytes=self._max_bytes
        )
        return handle_from_create(data, parse_interaction)

    async def fetch(self, vendor_id: str) -> TurnStatus:
        data = await http.get(
            self._client, self._url(vendor_id), await self._headers(), max_bytes=self._max_bytes
        )
        return parse_interaction(data)

    async def cancel(self, vendor_id: str) -> TurnStatus:
        url = self._url(vendor_id, "/cancel")
        data = await http.post(
            self._client, url, await self._headers(), "cancel", max_bytes=self._max_bytes
        )
        return parse_interaction(data)

    async def aclose(self) -> None:
        await self._client.aclose()
