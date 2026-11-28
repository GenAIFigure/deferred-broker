"""Webhook URL validation and a network backend that connects only to vetted IPs.

Two checks guard every outbound webhook:

1. ``validate_url`` checks the URL shape (scheme, credentials, port, literal
   IP forms) and, at submit time, resolves the host and vets every address.
2. ``VettingBackend`` resolves the host again at connect time, vets every
   address and opens the TCP connection to the vetted IP itself. httpcore
   still passes the original hostname for TLS SNI and certificate checks, so
   a DNS answer that changes between check and connect cannot redirect the
   request (DNS rebinding).
"""

from __future__ import annotations

import asyncio
import ipaddress
import socket
import ssl
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from urllib.parse import urlsplit

import httpcore
import httpx

from deferred_broker.config import Settings
from deferred_broker.logging import get_logger

log = get_logger(__name__)

IPAddress = ipaddress.IPv4Address | ipaddress.IPv6Address
Resolver = Callable[[str, int], Awaitable[list[str]]]

_EXTRA_BLOCKED = [
    ipaddress.ip_network("100.64.0.0/10"),  # CGNAT shared address space
    ipaddress.ip_network("fc00::/7"),  # IPv6 unique local
    ipaddress.ip_network("64:ff9b::/96"),  # NAT64 well-known prefix
    ipaddress.ip_network("64:ff9b:1::/48"),  # NAT64 local-use prefix
    ipaddress.ip_network("2002::/16"),  # 6to4
    ipaddress.ip_network("2001::/32"),  # Teredo
    ipaddress.ip_network("::/96"),  # IPv4-compatible (deprecated)
]


class WebhookURLError(ValueError):
    pass


def blocked_class(ip: IPAddress) -> str | None:
    """Return the class that makes ``ip`` non-public (loopback, private, ...), or None."""
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        inner = blocked_class(ip.ipv4_mapped)
        return f"IPv4-mapped {inner}" if inner else None
    checks = [
        (ip.is_loopback, "loopback"),
        (ip.is_link_local, "link-local"),
        (ip.is_multicast, "multicast"),
        (ip.is_unspecified, "unspecified"),
        (ip.is_reserved, "reserved"),
        (ip.is_private, "private"),
        (any(ip in net for net in _EXTRA_BLOCKED if net.version == ip.version), "special-use"),
        (not ip.is_global, "not globally routable"),
    ]
    for hit, reason in checks:
        if hit:
            return reason
    return None


def blocked_reason(ip: IPAddress) -> str | None:
    """Return why ``ip`` is not a public unicast address, with the address, or None."""
    kind = blocked_class(ip)
    return f"{kind} address {ip}" if kind else None


def _literal_ip(host: str) -> IPAddress | None:
    try:
        return ipaddress.ip_address(host)
    except ValueError:
        pass
    # inet_aton accepts legacy forms such as 2130706433, 0x7f.1, 0177.0.0.1 and 127.1.
    try:
        packed = socket.inet_aton(host)
    except OSError:
        return None
    raise WebhookURLError(
        f"non-canonical IPv4 literal {host!r} ({ipaddress.IPv4Address(packed)}) is not allowed"
    )


@dataclass(frozen=True)
class Target:
    scheme: str
    host: str
    port: int


def check_shape(url: str, settings: Settings) -> Target:
    """Validate a webhook URL without DNS. Raises WebhookURLError."""
    try:
        parts = urlsplit(url)
        port = parts.port
    except ValueError as exc:
        raise WebhookURLError(f"invalid URL: {exc}") from exc
    scheme = parts.scheme.lower()
    if scheme != "https" and not (scheme == "http" and settings.webhook_allow_http):
        raise WebhookURLError("webhook_url must use https")
    if parts.username is not None or parts.password is not None:
        raise WebhookURLError("webhook_url must not contain credentials")
    host = (parts.hostname or "").rstrip(".")
    if not host:
        raise WebhookURLError("webhook_url has no host")
    if "%" in host:
        raise WebhookURLError("IPv6 zone identifiers are not allowed")
    port = port or (443 if scheme == "https" else 80)
    allowed = settings.webhook_allowed_ports
    if allowed is not None and port not in allowed:
        raise WebhookURLError(f"port {port} is not in BROKER_WEBHOOK_ALLOWED_PORTS")
    literal = _literal_ip(host)
    if literal is not None and not settings.webhook_allow_private:
        reason = blocked_reason(literal)
        if reason:
            raise WebhookURLError(f"webhook_url points to a {reason}")
    return Target(scheme, host, port)


async def system_resolver(host: str, port: int) -> list[str]:
    loop = asyncio.get_running_loop()
    infos = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    return list(dict.fromkeys(str(info[4][0]) for info in infos))


async def vet_host(host: str, port: int, resolver: Resolver, allow_private: bool) -> list[str]:
    """Resolve ``host`` and return its addresses if every one of them is allowed."""
    try:
        literal = ipaddress.ip_address(host)
    except ValueError:
        literal = None
    if literal is not None:
        addresses = [str(literal)]
    else:
        try:
            addresses = await resolver(host, port)
        except OSError as exc:
            raise WebhookURLError(f"cannot resolve {host!r}") from exc
    if not addresses:
        raise WebhookURLError(f"{host!r} resolves to no address")
    if not allow_private:
        for address in addresses:
            ip = ipaddress.ip_address(address.split("%")[0])
            kind = blocked_class(ip)
            if kind is None:
                continue
            if literal is not None:
                raise WebhookURLError(f"{host!r} is a {kind} address")
            # The resolved address stays out of the message: it would map internal names.
            log.debug(
                "webhook host resolves to a blocked address",
                extra={"host": host, "address": str(ip)},
            )
            raise WebhookURLError(f"{host!r} resolves to a {kind} address")
    return addresses


async def validate_url(url: str, settings: Settings, resolver: Resolver) -> Target:
    """Full submit-time check: shape plus resolution of the host."""
    target = check_shape(url, settings)
    await vet_host(target.host, target.port, resolver, settings.webhook_allow_private)
    return target


class VettingBackend(httpcore.AsyncNetworkBackend):
    """Resolves, vets and connects to the vetted IP; TLS keeps the original hostname."""

    def __init__(
        self,
        resolver: Resolver,
        allow_private: bool,
        inner: httpcore.AsyncNetworkBackend | None = None,
    ) -> None:
        self._resolver = resolver
        self._allow_private = allow_private
        self._inner = inner or httpcore.AnyIOBackend()

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        try:
            addresses = await vet_host(host, port, self._resolver, self._allow_private)
        except WebhookURLError as exc:
            raise httpcore.ConnectError(str(exc)) from exc
        last: Exception | None = None
        for address in addresses:
            try:
                return await self._inner.connect_tcp(
                    address, port, timeout, local_address, socket_options
                )
            except (httpcore.ConnectError, httpcore.ConnectTimeout) as exc:
                last = exc
        raise httpcore.ConnectError(f"could not connect to {host!r}") from last

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        raise httpcore.ConnectError("unix sockets are not allowed for webhooks")

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)


def vetted_client(
    settings: Settings,
    resolver: Resolver = system_resolver,
    inner: httpcore.AsyncNetworkBackend | None = None,
    ssl_context: ssl.SSLContext | None = None,
) -> httpx.AsyncClient:
    """httpx client for webhook delivery: vetted connects, no redirects, no env proxies."""
    transport = httpx.AsyncHTTPTransport(trust_env=False, retries=0)
    # httpx has no public hook for the network backend, so the pool is replaced
    # with an equivalent one that uses the vetting backend.
    transport._pool = httpcore.AsyncConnectionPool(
        ssl_context=ssl_context or httpx.create_ssl_context(trust_env=False),
        max_connections=10,
        max_keepalive_connections=0,
        network_backend=VettingBackend(resolver, settings.webhook_allow_private, inner),
    )
    return httpx.AsyncClient(
        transport=transport,
        timeout=httpx.Timeout(settings.webhook_timeout_seconds),
        follow_redirects=False,
        trust_env=False,
    )
