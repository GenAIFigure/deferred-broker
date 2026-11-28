import ipaddress

import httpcore
import httpx
import pytest

from deferred_broker.config import Settings
from deferred_broker.ssrf import (
    VettingBackend,
    WebhookURLError,
    blocked_reason,
    check_shape,
    validate_url,
    vetted_client,
)

TOKEN = "t" * 32


def settings(**env: str) -> Settings:
    return Settings.from_env({"BROKER_API_TOKEN": TOKEN, **env})


BLOCKED = [
    "127.0.0.1",
    "127.255.255.254",
    "10.0.0.1",
    "172.16.0.1",
    "192.168.1.1",
    "169.254.169.254",
    "100.64.0.1",
    "100.127.255.254",
    "0.0.0.0",  # noqa: S104
    "224.0.0.1",
    "239.255.255.250",
    "240.0.0.1",
    "255.255.255.255",
    "192.0.2.1",
    "198.18.0.1",
    "::1",
    "::",
    "fe80::1",
    "fc00::1",
    "fd12:3456::1",
    "ff02::1",
    "::ffff:127.0.0.1",
    "::ffff:10.0.0.1",
    "::ffff:169.254.169.254",
    "::127.0.0.1",
    "64:ff9b::a9fe:a9fe",
    "64:ff9b::7f00:1",
    "64:ff9b:1::1",
    "2002:7f00:1::",
    "2001::1",
    "2001:db8::1",
]
ALLOWED = ["93.184.216.34", "8.8.8.8", "2606:4700:4700::1111", "::ffff:8.8.8.8"]


@pytest.mark.parametrize("address", BLOCKED)
def test_blocked_ranges(address):
    assert blocked_reason(ipaddress.ip_address(address)) is not None


@pytest.mark.parametrize("address", ALLOWED)
def test_public_addresses_allowed(address):
    assert blocked_reason(ipaddress.ip_address(address)) is None


def test_http_rejected_by_default_and_allowed_by_flag():
    with pytest.raises(WebhookURLError, match="https"):
        check_shape("http://hooks.example.com/x", settings())
    assert check_shape("http://hooks.example.com/x", settings(BROKER_WEBHOOK_ALLOW_HTTP="true"))


@pytest.mark.parametrize("url", ["ftp://example.com/", "file:///etc/passwd", "gopher://x/"])
def test_other_schemes_rejected(url):
    with pytest.raises(WebhookURLError):
        check_shape(url, settings(BROKER_WEBHOOK_ALLOW_HTTP="true"))


def test_credentials_rejected():
    with pytest.raises(WebhookURLError, match="credentials"):
        check_shape("https://user:pw@hooks.example.com/", settings())
    with pytest.raises(WebhookURLError, match="credentials"):
        check_shape("https://user@hooks.example.com/", settings())


@pytest.mark.parametrize(
    "host",
    ["2130706433", "0x7f000001", "0177.0.0.1", "127.1", "0x7f.0.0.1", "017700000001", "10.1"],
)
def test_numeric_hostname_forms_rejected(host):
    with pytest.raises(WebhookURLError, match="non-canonical"):
        check_shape(f"https://{host}/hook", settings())


@pytest.mark.parametrize(
    "url",
    [
        "https://127.0.0.1/",
        "https://169.254.169.254/latest/meta-data/",
        "https://[::1]/",
        "https://[::ffff:127.0.0.1]/",
        "https://[::ffff:7f00:1]/",
        "https://[64:ff9b::a9fe:a9fe]/",
        "https://[fd00::1]:8443/",
    ],
)
def test_literal_private_ips_rejected(url):
    with pytest.raises(WebhookURLError):
        check_shape(url, settings())


def test_ipv6_zone_id_rejected():
    with pytest.raises(WebhookURLError, match="zone"):
        check_shape("https://[fe80::1%25eth0]/", settings())


def test_port_allowlist():
    s = settings(BROKER_WEBHOOK_ALLOWED_PORTS="443")
    assert check_shape("https://hooks.example.com/", s).port == 443
    with pytest.raises(WebhookURLError, match="port"):
        check_shape("https://hooks.example.com:8443/", s)


def resolver_for(*answers: list[str]):
    calls: list[str] = []

    async def resolve(host: str, port: int) -> list[str]:
        calls.append(host)
        return answers[min(len(calls), len(answers)) - 1]

    resolve.calls = calls  # type: ignore[attr-defined]
    return resolve


async def test_hostname_resolving_to_private_ip_rejected():
    with pytest.raises(WebhookURLError, match="private"):
        await validate_url("https://evil.example/", settings(), resolver_for(["10.0.0.5"]))


async def test_any_private_answer_rejects_the_host():
    resolve = resolver_for(["93.184.216.34", "127.0.0.1"])
    with pytest.raises(WebhookURLError, match="loopback"):
        await validate_url("https://mixed.example/", settings(), resolve)


async def test_allow_private_lifts_the_block():
    s = settings(BROKER_WEBHOOK_ALLOW_PRIVATE="true")
    await validate_url("https://local.example/", s, resolver_for(["127.0.0.1"]))
    assert check_shape("https://127.0.0.1/", s)


class RecordingStream(httpcore.AsyncMockStream):
    def __init__(self, buffer: list[bytes], log: list[tuple[str, str]]) -> None:
        super().__init__(list(buffer))
        self._log = log

    async def start_tls(self, ssl_context, server_hostname=None, timeout=None):
        self._log.append(("tls", server_hostname))
        return self


class RecordingBackend(httpcore.AsyncNetworkBackend):
    def __init__(self, buffer: list[bytes]) -> None:
        self.buffer = buffer
        self.log: list[tuple[str, str]] = []

    async def connect_tcp(self, host, port, timeout=None, local_address=None, socket_options=None):
        self.log.append(("tcp", f"{host}:{port}"))
        return RecordingStream(self.buffer, self.log)

    async def sleep(self, seconds: float) -> None:
        return None


OK = [b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n"]
REDIRECT = [b"HTTP/1.1 302 Found\r\nLocation: http://169.254.169.254/\r\nContent-Length: 0\r\n\r\n"]


async def test_connects_to_vetted_ip_with_original_sni():
    inner = RecordingBackend(OK)
    client = vetted_client(settings(), resolver_for(["93.184.216.34"]), inner)
    response = await client.post("https://hooks.example.com/in", content=b"{}")
    assert response.status_code == 204
    assert inner.log == [("tcp", "93.184.216.34:443"), ("tls", "hooks.example.com")]
    await client.aclose()


async def test_dns_rebinding_blocked_at_connect():
    resolve = resolver_for(["93.184.216.34"], ["127.0.0.1"])
    s = settings()
    await validate_url("https://rebind.example/", s, resolve)  # first answer: public
    inner = RecordingBackend(OK)
    client = vetted_client(s, resolve, inner)
    with pytest.raises(httpx.ConnectError, match="loopback"):
        await client.post("https://rebind.example/", content=b"{}")
    assert inner.log == []  # never connected anywhere
    await client.aclose()


async def test_redirects_not_followed():
    inner = RecordingBackend(REDIRECT)
    client = vetted_client(settings(), resolver_for(["93.184.216.34"]), inner)
    response = await client.post("https://hooks.example.com/in", content=b"{}")
    assert response.status_code == 302
    assert [e for e in inner.log if e[0] == "tcp"] == [("tcp", "93.184.216.34:443")]
    await client.aclose()


async def test_client_ignores_proxy_environment(monkeypatch):
    monkeypatch.setenv("HTTPS_PROXY", "http://10.0.0.1:3128")
    inner = RecordingBackend(OK)
    client = vetted_client(settings(), resolver_for(["93.184.216.34"]), inner)
    await client.post("https://hooks.example.com/in", content=b"{}")
    assert inner.log[0] == ("tcp", "93.184.216.34:443")
    await client.aclose()


async def test_unix_sockets_refused():
    backend = VettingBackend(resolver_for(["93.184.216.34"]), allow_private=False)
    with pytest.raises(httpcore.ConnectError):
        await backend.connect_unix_socket("/var/run/docker.sock")


async def test_hostname_rejection_names_the_class_not_the_address():
    s = settings()
    for answer, kind in (
        ("10.1.2.3", "private"),
        ("::1", "loopback"),
        ("169.254.169.254", "link-local"),
        ("::ffff:10.0.0.1", "IPv4-mapped private"),
    ):
        with pytest.raises(WebhookURLError) as caught:
            await validate_url("https://internal.example/", s, resolver_for([answer]))
        message = str(caught.value)
        assert f"resolves to a {kind} address" in message
        assert answer not in message
    # A literal IP is what the caller sent, so it may be echoed.
    with pytest.raises(WebhookURLError, match=r"127\.0\.0\.1"):
        check_shape("https://127.0.0.1/", s)


async def test_vetted_client_really_uses_the_vetting_backend(monkeypatch):
    # vetted_client swaps a private httpx attribute (transport._pool). If a future httpx
    # stops using it, deliveries would bypass the vetting backend; this test then fails.
    seen: list[tuple[str, int]] = []
    original = VettingBackend.connect_tcp

    async def spy(self, host, port, *args, **kwargs):
        seen.append((host, port))
        return await original(self, host, port, *args, **kwargs)

    monkeypatch.setattr(VettingBackend, "connect_tcp", spy)
    inner = RecordingBackend(OK)
    client = vetted_client(settings(), resolver_for(["93.184.216.34"]), inner)
    response = await client.post("https://hooks.example.com/in", content=b"{}")
    assert response.status_code == 204
    assert seen == [("hooks.example.com", 443)]
    assert inner.log[0] == ("tcp", "93.184.216.34:443")
    await client.aclose()
