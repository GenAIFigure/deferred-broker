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
import http.cookiejar
import ipaddress
import socket
import ssl
import unicodedata
import urllib.request
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from urllib.parse import unquote, urlsplit

import httpcore
import httpx

from deferred_broker.config import ENCODED_SEPARATOR, Settings, path_problem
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


class ResolveBusy(WebhookURLError):
    """Every submit-time lookup slot stayed taken until the deadline: retry later."""


class ResolveTimeout(WebhookURLError):
    """A submit-time lookup did not finish by the deadline: transient, retry later."""


def blocked_class(ip: IPAddress) -> str | None:
    """Return the class that makes ``ip`` non-public (loopback, private, ...), or None."""
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        inner = blocked_class(ip.ipv4_mapped)
        return f"IPv4-mapped {inner}" if inner else None
    checks = [
        (ip.is_loopback, "loopback"),
        (ip.is_link_local, "link-local"),
        # fec0::/10 (RFC 3879 deprecated it, but networks may still route it). Python
        # counts it as global, so it needs its own check.
        (isinstance(ip, ipaddress.IPv6Address) and ip.is_site_local, "site-local"),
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


_NAT64_WKP = ipaddress.ip_network("64:ff9b::/96")
_IPV4_COMPATIBLE = ipaddress.ip_network("::/96")
_SIX_TO_FOUR = ipaddress.ip_network("2002::/16")
_SIIT = ipaddress.ip_network("::ffff:0:0:0/96")  # IPv4-translated (RFC 2765)
# NAT64 local-use prefix (RFC 8215): the IPv4 position depends on the prefix length
# the operator chose, so the whole range is refused.
_NAT64_LOCAL = ipaddress.ip_network("64:ff9b:1::/48")
# Cloud metadata services outside link-local: AWS over IPv6 (a ULA address),
# Alibaba Cloud (CGNAT range) and the Azure wireserver (a global address).
_METADATA = frozenset(
    ipaddress.ip_address(a) for a in ("fd00:ec2::254", "100.100.100.200", "168.63.129.16")
)


def _embedded_ipv4(ip: ipaddress.IPv6Address) -> ipaddress.IPv4Address | None:
    """The IPv4 address carried by a mapped, compatible, NAT64 or 6to4 IPv6 address."""
    if ip.ipv4_mapped is not None:
        return ip.ipv4_mapped
    if ip in _NAT64_WKP or ip in _SIIT or (ip in _IPV4_COMPATIBLE and int(ip) > 1):
        return ipaddress.IPv4Address(int(ip) & 0xFFFFFFFF)
    if ip in _SIX_TO_FOUR:
        return ip.sixtofour
    if ip.teredo is not None:
        return ip.teredo[1]  # the client address, already de-obfuscated
    return None


def always_blocked(ip: IPAddress) -> str | None:
    """Targets refused even with BROKER_WEBHOOK_ALLOW_PRIVATE.

    Link-local, which holds the cloud instance metadata service (169.254.169.254), also
    inside IPv4-mapped, IPv4-compatible, IPv4-translated, NAT64 well-known, 6to4 and
    Teredo addresses; the NAT64 local-use range; and the metadata addresses in _METADATA.
    """
    if ip in _METADATA:
        return "cloud metadata"
    if isinstance(ip, ipaddress.IPv6Address):
        if ip in _NAT64_LOCAL:
            return "NAT64 local-use"
        inner = _embedded_ipv4(ip)
        if inner is not None and (inner.is_link_local or inner in _METADATA):
            return "link-local or metadata (embedded IPv4)"
    return "link-local" if ip.is_link_local else None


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
    """Validate a webhook URL without DNS. Raises WebhookURLError.

    The URL must also parse for httpx, which sends it: a URL that only
    ``urlsplit`` accepts would fail at every delivery attempt instead of at submit.
    """
    if any(unicodedata.category(c) == "Cc" for c in url):
        raise WebhookURLError("webhook_url must not contain control characters")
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
    # A receiver may decode %2e%2e to "..", so the path the broker matched against
    # the endpoint registry would not be the path the receiver serves.
    if any(unquote(segment) in (".", "..") for segment in parts.path.split("/")):
        raise WebhookURLError("webhook_url must not contain dot segments")
    # For the same reason: a receiver or proxy may decode %2F or %5C to a separator, or
    # read a backslash as "/", so "/a/..%2Fb" could be served as "/b" while it matched
    # the endpoint "/a". httpx sends all three unchanged.
    if "\\" in url:
        raise WebhookURLError("webhook_url must not contain a backslash")
    if ENCODED_SEPARATOR.search(parts.path):
        raise WebhookURLError(
            "webhook_url must not contain an encoded slash or backslash (%2F, %5C) in its path"
        )
    # Likewise a receiver decodes "/%61pp" to "/app" and "/%5B" to "/[" before routing,
    # so every byte must have one accepted spelling, or a delivery matched to one
    # endpoint could be routed to a path another endpoint owns (config.path_problem).
    problem = path_problem(parts.path)
    if problem is not None:
        raise WebhookURLError(f"webhook_url {problem}")
    port = port or (443 if scheme == "https" else 80)
    allowed = settings.webhook_allowed_ports
    if allowed is not None and port not in allowed:
        raise WebhookURLError(f"port {port} is not in BROKER_WEBHOOK_ALLOWED_PORTS")
    literal = _literal_ip(host)
    if literal is not None:
        always = always_blocked(literal)
        if always:
            raise WebhookURLError(f"webhook_url points to a {always} address {literal}")
        reason = None if settings.webhook_allow_private else blocked_reason(literal)
        if reason:
            raise WebhookURLError(f"webhook_url points to a {reason}")
    # Last, so the specific messages above win for URLs both parsers reject.
    try:
        httpx.URL(url)
    except httpx.InvalidURL as exc:
        raise WebhookURLError(f"invalid URL: {exc}") from exc
    return Target(scheme, host, port)


async def system_resolver(host: str, port: int) -> list[str]:
    loop = asyncio.get_running_loop()
    infos = await loop.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    return list(dict.fromkeys(str(info[4][0]) for info in infos))


class SubmitResolver:
    """Submit-time DNS with a deadline per lookup and a cap on lookups in flight.

    ``getaddrinfo`` runs in a worker thread that cannot be cancelled, so a lookup keeps
    its slot until it really ends, also after its caller gave up at the deadline. A
    slow resolver therefore fills at most ``concurrency`` threads.
    """

    def __init__(self, resolver: Resolver, timeout: float, concurrency: int) -> None:
        self._resolver = resolver
        self._timeout = timeout
        self._slots = asyncio.Semaphore(concurrency)

    async def __call__(self, host: str, port: int) -> list[str]:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._timeout
        try:
            async with asyncio.timeout_at(deadline):
                await self._slots.acquire()
        except TimeoutError:
            raise ResolveBusy(
                "too many webhook host lookups are in progress; retry later"
            ) from None
        lookup = asyncio.ensure_future(self._resolver(host, port))
        lookup.add_done_callback(self._release)
        # asyncio.wait neither cancels the lookup at the deadline nor when the caller is
        # cancelled, so the lookup keeps its slot until it ends. asyncio.shield did the
        # same, but on Python 3.14 it reports a lookup that fails after its caller left
        # to the loop's exception handler.
        done, _ = await asyncio.wait({lookup}, timeout=max(0.0, deadline - loop.time()))
        if lookup not in done:
            raise ResolveTimeout(
                f"{host!r} did not resolve within BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS "
                f"({self._timeout:g} s); retry later"
            )
        return lookup.result()

    def _release(self, lookup: asyncio.Future[list[str]]) -> None:
        self._slots.release()
        # Retrieved so an error after the deadline is not reported as never retrieved.
        if not lookup.cancelled():
            lookup.exception()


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
    for address in addresses:
        ip = ipaddress.ip_address(address.split("%")[0])
        kind = always_blocked(ip) or (None if allow_private else blocked_class(ip))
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


def check_vetting_pool(transport: httpx.AsyncHTTPTransport, backend: VettingBackend) -> None:
    """Fail at startup if the transport would not connect through ``backend``.

    Both attributes are private to httpx and httpcore (pinned below the next
    httpx minor in pyproject.toml). If a release renames or ignores them,
    deliveries would bypass the vetting backend, so the broker refuses to start.
    """
    pool = getattr(transport, "_pool", None)
    if not isinstance(pool, httpcore.AsyncConnectionPool):
        raise RuntimeError("webhook transport has no httpcore connection pool; SSRF guard inactive")
    if getattr(pool, "_network_backend", None) is not backend:
        raise RuntimeError(
            "webhook connection pool does not use the vetting network backend; SSRF guard inactive"
        )


class _NoCookies(http.cookiejar.DefaultCookiePolicy):
    """Refuses to store or send any cookie."""

    def set_ok(self, cookie: http.cookiejar.Cookie, request: urllib.request.Request) -> bool:
        return False

    def return_ok(self, cookie: http.cookiejar.Cookie, request: urllib.request.Request) -> bool:
        return False

    def domain_return_ok(self, domain: str, request: urllib.request.Request) -> bool:
        return False

    def path_return_ok(self, path: str, request: urllib.request.Request) -> bool:
        return False


def callback_client(transport: httpx.AsyncBaseTransport, timeout: float) -> httpx.AsyncClient:
    """The webhook client around ``transport``: no redirects, env proxies or cookies.

    httpx keeps one cookie jar per client and fills it from every response, read or
    not, so a cookie set by one receiver would go out with a later job's delivery.
    """
    return httpx.AsyncClient(
        transport=transport,
        timeout=httpx.Timeout(timeout),
        follow_redirects=False,
        trust_env=False,
        cookies=http.cookiejar.CookieJar(policy=_NoCookies()),
    )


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
    backend = VettingBackend(resolver, settings.webhook_allow_private, inner)
    pool = httpcore.AsyncConnectionPool(
        ssl_context=ssl_context or httpx.create_ssl_context(trust_env=False),
        max_connections=10,
        max_keepalive_connections=0,
        network_backend=backend,
    )
    transport._pool = pool
    check_vetting_pool(transport, backend)
    return callback_client(transport, settings.webhook_timeout_seconds)
