"""IPv6 site-local (F3), no cookies on callbacks (F4), bounded submit DNS (F7), new limits."""

import asyncio
import gc
import ipaddress

import httpcore
import httpx
import pytest
from pydantic import ValidationError

from deferred_broker.config import Settings
from deferred_broker.ssrf import (
    ResolveBusy,
    SubmitResolver,
    WebhookURLError,
    blocked_reason,
    callback_client,
    check_shape,
    validate_url,
    vetted_client,
)

TOKEN = "t" * 32


def settings(**env: str) -> Settings:
    return Settings.from_env({"BROKER_API_TOKEN": TOKEN, **env})


# F3: fec0::/10


@pytest.mark.parametrize("address", ["fec0::1", "fec0:1234::5", "feff:ffff:ffff:ffff::1"])
def test_site_local_is_blocked(address):
    ip = ipaddress.ip_address(address)
    assert ip.is_global  # Python's own view, which is why the check is explicit
    assert blocked_reason(ip) == f"site-local address {ip}"


def test_neighbours_of_site_local_keep_their_class():
    assert blocked_reason(ipaddress.ip_address("febf::1")).startswith("link-local")
    assert blocked_reason(ipaddress.ip_address("ff00::1")).startswith("multicast")


def test_site_local_literal_is_refused_at_submit():
    with pytest.raises(WebhookURLError, match="site-local"):
        check_shape("https://[fec0::1]/hook", settings())


async def test_site_local_answer_is_refused_at_submit():
    async def resolver(host, port):
        return ["2606:4700:4700::1111", "fec0::5"]

    with pytest.raises(WebhookURLError, match="site-local") as caught:
        await validate_url("https://site.example/hook", settings(), resolver)
    assert "fec0" not in str(caught.value)  # resolved addresses stay out of the message


async def test_site_local_answer_is_refused_at_connect():
    class Never(httpcore.AsyncNetworkBackend):
        async def connect_tcp(self, *args, **kwargs):
            raise AssertionError("must not connect")

    async def resolver(host, port):
        return ["fec0::5"]

    client = vetted_client(settings(), resolver, Never())
    with pytest.raises(httpx.ConnectError, match="site-local"):
        await client.post("https://site.example/hook", content=b"{}")
    await client.aclose()


async def test_allow_private_also_allows_site_local():
    s = settings(BROKER_WEBHOOK_ALLOW_PRIVATE="true")
    assert check_shape("https://[fec0::1]/hook", s)

    async def resolver(host, port):
        return ["fec0::5"]

    await validate_url("https://site.example/hook", s, resolver)


# F4: callbacks neither store nor send cookies


def setting_cookie(seen: list[str | None]):
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers.get("cookie"))
        return httpx.Response(
            200, headers=[("set-cookie", "sid=from-a; Path=/"), ("set-cookie", "x=1")]
        )

    return handler


async def test_callback_client_keeps_no_cookies():
    seen: list[str | None] = []
    client = callback_client(httpx.MockTransport(setting_cookie(seen)), 5.0)
    # Streamed and closed unread, as WebhookQueue.deliver sends.
    for url in ("https://hooks.example.com/a", "https://hooks.example.com/b"):
        response = await client.send(client.build_request("POST", url, content=b"{}"), stream=True)
        await response.aclose()
    assert seen == [None, None]
    assert len(client.cookies.jar) == 0
    await client.aclose()


def test_plain_client_would_have_leaked_the_cookie():
    # The behaviour the callback client must not have: httpx's default jar.
    seen: list[str | None] = []
    client = httpx.Client(transport=httpx.MockTransport(setting_cookie(seen)))
    client.post("https://hooks.example.com/a")
    client.post("https://hooks.example.com/b")
    assert seen[1] is not None and "sid=from-a" in seen[1]


class CapturingStream(httpcore.AsyncMockStream):
    def __init__(self, buffer: list[bytes], written: list[bytes]) -> None:
        super().__init__(list(buffer))
        self._written = written

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:
        self._written.append(buffer)

    async def start_tls(self, ssl_context, server_hostname=None, timeout=None):
        return self


class CapturingBackend(httpcore.AsyncNetworkBackend):
    def __init__(self) -> None:
        self.written: list[bytes] = []

    async def connect_tcp(self, host, port, timeout=None, local_address=None, socket_options=None):
        answer = (
            b"HTTP/1.1 204 No Content\r\n"
            b"Set-Cookie: sid=from-a; Path=/\r\n"
            b"Content-Length: 0\r\n\r\n"
        )
        return CapturingStream([answer], self.written)

    async def sleep(self, seconds: float) -> None:
        return None


async def test_vetted_client_sends_no_cookie_on_the_next_delivery():
    async def resolver(host, port):
        return ["93.184.216.34"]

    backend = CapturingBackend()
    client = vetted_client(settings(), resolver, backend)
    for path in ("/a", "/b"):
        response = await client.send(
            client.build_request("POST", f"https://hooks.example.com{path}", content=b"{}"),
            stream=True,
        )
        await response.aclose()
    sent = b"".join(backend.written).lower()
    assert sent.count(b"post /") == 2
    assert b"cookie" not in sent
    await client.aclose()


# F7: submit-time DNS is bounded


async def test_slow_lookup_ends_at_the_deadline():
    async def slow(host, port):
        await asyncio.sleep(3600)
        return []

    bounded = SubmitResolver(slow, timeout=0.05, concurrency=4)
    with pytest.raises(WebhookURLError, match="BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS") as caught:
        await asyncio.wait_for(bounded("slow.example", 443), timeout=5)
    assert not isinstance(caught.value, ResolveBusy)


async def test_slot_stays_taken_until_the_lookup_really_ends():
    release = asyncio.Event()
    calls: list[str] = []

    async def stuck(host, port):
        calls.append(host)
        await release.wait()
        return ["93.184.216.34"]

    bounded = SubmitResolver(stuck, timeout=0.05, concurrency=1)
    with pytest.raises(WebhookURLError):
        await bounded("first.example", 443)
    # The first lookup is past its deadline but still running: no slot for another.
    with pytest.raises(ResolveBusy):
        await bounded("second.example", 443)
    assert calls == ["first.example"]
    release.set()
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert await bounded("third.example", 443) == ["93.184.216.34"]


async def test_failed_lookup_after_the_deadline_is_not_reported_unretrieved():
    gate = asyncio.Event()

    async def failing(host, port):
        await gate.wait()
        raise OSError("no such host")

    loop = asyncio.get_running_loop()
    unhandled: list[dict] = []
    loop.set_exception_handler(lambda _loop, context: unhandled.append(context))
    try:
        bounded = SubmitResolver(failing, timeout=0.01, concurrency=1)
        with pytest.raises(WebhookURLError):
            await bounded("gone.example", 443)
        gate.set()
        for _ in range(3):
            await asyncio.sleep(0)
        gc.collect()
        assert unhandled == []
    finally:
        loop.set_exception_handler(None)


async def test_resolver_errors_pass_through():
    async def failing(host, port):
        raise OSError("no such host")

    bounded = SubmitResolver(failing, timeout=1, concurrency=1)
    with pytest.raises(OSError):
        await bounded("gone.example", 443)
    # vet_host turns the OSError into the usual rejection.
    with pytest.raises(WebhookURLError, match="cannot resolve"):
        await validate_url("https://gone.example/", settings(), bounded)


# New settings: defaults and ranges


def test_new_limits_defaults():
    s = settings()
    assert s.webhook_dns_timeout_seconds == 5.0
    assert s.webhook_dns_concurrency == 8
    assert s.body_read_timeout_seconds == 30.0
    assert s.trusted_hosts is None


@pytest.mark.parametrize(
    "env",
    [
        {"BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS": "0"},
        {"BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS": "61"},
        {"BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS": "inf"},
        {"BROKER_WEBHOOK_DNS_CONCURRENCY": "0"},
        {"BROKER_WEBHOOK_DNS_CONCURRENCY": "65"},
        {"BROKER_BODY_READ_TIMEOUT_SECONDS": "0"},
        {"BROKER_BODY_READ_TIMEOUT_SECONDS": "601"},
        {"BROKER_BODY_READ_TIMEOUT_SECONDS": "nan"},
        {"BROKER_TRUSTED_HOSTS": "https://broker.example.com"},
        {"BROKER_TRUSTED_HOSTS": "broker.example.com:8000"},
        {"BROKER_TRUSTED_HOSTS": "*"},
        {"BROKER_TRUSTED_HOSTS": "broker.example.com/path"},
        {"BROKER_TRUSTED_HOSTS": "a..example.com"},
    ],
)
def test_new_limits_out_of_range_are_refused(env):
    with pytest.raises(ValidationError) as caught:
        settings(**env)
    ((name, _),) = env.items()
    assert name in str(caught.value)


def test_trusted_hosts_parse():
    s = settings(BROKER_TRUSTED_HOSTS=" Broker.Example.com, *.internal.example ,10.0.0.5")
    assert s.trusted_hosts == ("broker.example.com", "*.internal.example", "10.0.0.5")
    assert settings(BROKER_TRUSTED_HOSTS=" , ").trusted_hosts is None
