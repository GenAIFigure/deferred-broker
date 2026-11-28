"""Google Interactions API adapter for the Deferred tier (global endpoint only).

Tested against the documented samples only; no live Google call was made.

Sources (checked 2026-11-28):
  https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/deferred-tier
  https://docs.cloud.google.com/gemini-enterprise-agent-platform/reference/models/interactions-api
  https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/capabilities/interactions/developer-guide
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
from deferred_broker.providers import http
from deferred_broker.providers.base import (
    ToolCall,
    TurnHandle,
    TurnRequest,
    TurnStatus,
    Usage,
)
from deferred_broker.states import JobState

log = get_logger(__name__)

DEFAULT_BASE_URL = "https://aiplatform.googleapis.com/v1"
# Unverified: the OAuth scope; the docs show `gcloud auth print-access-token`, which uses it.
ADC_SCOPES = ["https://www.googleapis.com/auth/cloud-platform"]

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


class StaticToken:
    def __init__(self, token: SecretStr) -> None:
        self._token = token

    async def token(self) -> str:
        return self._token.get_secret_value()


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
        async with self._lock:
            if not self._credentials.valid:
                request = self._transport.Request()
                await asyncio.to_thread(self._credentials.refresh, request)
            return str(self._credentials.token)


def _int(value: Any) -> int:
    return value if isinstance(value, int) else 0


def parse_usage(raw: Any) -> Usage | None:
    if not isinstance(raw, dict):
        return None
    # Unverified: total_cached_tokens is a subset of total_input_tokens.
    return Usage(
        input_tokens=_int(raw.get("total_input_tokens")),
        cached_input_tokens=_int(raw.get("total_cached_tokens")),
        output_tokens=_int(raw.get("total_output_tokens")),
        thinking_tokens=_int(raw.get("total_thought_tokens")),
        tool_use_tokens=_int(raw.get("total_tool_use_tokens")),
    )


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
    for step in data.get("steps") or []:
        if not isinstance(step, dict):
            continue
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
    return TurnStatus(
        state=state,
        vendor_status=status,
        output_text="".join(texts) if texts else None,
        usage=parse_usage(data.get("usage")),
        error=sanitise(_error_text(data)),
        tool_calls=tuple(calls),
        continuation_token=str(token) if token else None,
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
        # Unverified: system_instruction as a plain string; the docs name the field only.
        body["system_instruction"] = request.instructions
    if request.max_output_tokens is not None:
        # Unverified: max_output_tokens inside generation_config.
        body["generation_config"] = {"max_output_tokens": request.max_output_tokens}
    if previous_interaction_id:
        body["previous_interaction_id"] = previous_interaction_id
    return body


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
    ) -> None:
        # base_url is a constructor argument for tests only, never read from the environment.
        project = quote(project_id, safe="")
        self._root = f"{base_url.rstrip('/')}/projects/{project}/locations/global/interactions"
        self._tokens = tokens
        self._client = client or http.new_client()

    async def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {await self._tokens.token()}"}

    def _url(self, vendor_id: str, suffix: str = "") -> str:
        return f"{self._root}/{quote(vendor_id, safe='')}{suffix}"

    async def submit(self, request: TurnRequest) -> TurnHandle:
        data = await http.create(
            self._client, self._root, build_body(request), await self._headers()
        )
        return TurnHandle(str(data["id"]), parse_interaction(data))

    async def continue_(self, previous_vendor_id: str, request: TurnRequest) -> TurnHandle:
        body = build_body(request, previous_interaction_id=previous_vendor_id)
        data = await http.create(self._client, self._root, body, await self._headers())
        return TurnHandle(str(data["id"]), parse_interaction(data))

    async def fetch(self, vendor_id: str) -> TurnStatus:
        data = await http.get(self._client, self._url(vendor_id), await self._headers())
        return parse_interaction(data)

    async def cancel(self, vendor_id: str) -> TurnStatus:
        url = self._url(vendor_id, "/cancel")
        data = await http.post(self._client, url, await self._headers(), "cancel")
        return parse_interaction(data)

    async def aclose(self) -> None:
        await self._client.aclose()
