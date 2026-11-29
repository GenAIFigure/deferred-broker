"""HTTP helpers shared by the vendor adapters.

Create calls are retried only when the request cannot have reached the
vendor (connect errors, pool timeouts) or the vendor refused it with 429.
A timeout or broken connection after the request was sent is never retried,
because a second create could start a second billed job. Reads (fetch) are
not retried here; the poller tries again on its next schedule.
"""

from __future__ import annotations

import asyncio
from typing import Any

import httpx

from deferred_broker.logging import sanitise
from deferred_broker.providers.base import ProviderError

CREATE_ATTEMPTS = 3
CREATE_BACKOFF_SECONDS = 1.0
DEFAULT_TIMEOUT = httpx.Timeout(60.0, connect=10.0)


def vendor_error(response: httpx.Response, action: str) -> ProviderError:
    message = f"HTTP {response.status_code}"
    try:
        body = response.json()
    except ValueError:
        body = None
    if isinstance(body, dict):
        err = body.get("error")
        if isinstance(err, dict):
            code = err.get("code") or err.get("status") or err.get("type")
            text = err.get("message")
            parts = [str(p) for p in (code, text) if p]
            if parts:
                message = f"HTTP {response.status_code}: " + ": ".join(parts)
    return ProviderError(
        sanitise(f"{action} failed, {message}") or action, status_code=response.status_code
    )


def json_body(response: httpx.Response, action: str, *, created: bool = False) -> dict[str, Any]:
    """Parse a vendor answer. ``created``: a 2xx to a create may mean a started job."""
    if response.status_code >= 400:
        raise vendor_error(response, action)
    try:
        data = response.json()
    except ValueError as exc:
        raise ProviderError(
            f"{action} failed, response is not JSON"
            + ("; outcome unknown, check the vendor console" if created else ""),
            outcome_unknown=created,
        ) from exc
    if not isinstance(data, dict):
        raise ProviderError(
            f"{action} failed, unexpected response shape"
            + ("; outcome unknown, check the vendor console" if created else ""),
            outcome_unknown=created,
        )
    return data


async def create(
    client: httpx.AsyncClient, url: str, body: dict[str, Any], headers: dict[str, str]
) -> dict[str, Any]:
    for attempt in range(1, CREATE_ATTEMPTS + 1):
        last = attempt == CREATE_ATTEMPTS
        try:
            response = await client.post(url, json=body, headers=headers)
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as exc:
            if last:
                raise ProviderError(
                    sanitise(f"create failed, could not connect: {exc}") or ""
                ) from exc
            await asyncio.sleep(CREATE_BACKOFF_SECONDS * attempt)
            continue
        except httpx.TransportError as exc:
            raise ProviderError(
                "create outcome unknown (the request may have reached the vendor); "
                "not retried to avoid a duplicate billed job",
                outcome_unknown=True,
            ) from exc
        if response.status_code == 429 and not last:
            await asyncio.sleep(CREATE_BACKOFF_SECONDS * attempt)
            continue
        return json_body(response, "create", created=True)
    raise AssertionError("unreachable")


async def get(
    client: httpx.AsyncClient, url: str, headers: dict[str, str], action: str = "fetch"
) -> dict[str, Any]:
    try:
        response = await client.get(url, headers=headers)
    except httpx.HTTPError as exc:
        raise ProviderError(sanitise(f"{action} failed: {type(exc).__name__}") or action) from exc
    return json_body(response, action)


async def post(
    client: httpx.AsyncClient,
    url: str,
    headers: dict[str, str],
    action: str,
    body: dict[str, Any] | None = None,
) -> dict[str, Any]:
    try:
        response = await client.post(url, headers=headers, json=body)
    except httpx.HTTPError as exc:
        raise ProviderError(sanitise(f"{action} failed: {type(exc).__name__}") or action) from exc
    return json_body(response, action)


def new_client(timeout: httpx.Timeout = DEFAULT_TIMEOUT) -> httpx.AsyncClient:
    # Vendor calls honour HTTPS_PROXY and custom CA settings from the environment.
    return httpx.AsyncClient(timeout=timeout, follow_redirects=False)
