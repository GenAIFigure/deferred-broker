"""Every byte of a webhook path has exactly one accepted spelling, so the broker never
judges a URL as owned by another registration than the one a once-decoding receiver
routes it to. A character RFC 3986 allows in a path segment (unreserved, sub-delims,
":" and "@") is accepted only literally; any other byte only percent-encoded, in either
hex case, which compares equal. A literal "[" and its encoding "%5B" are therefore not
two spellings of one path: the literal is refused. The sweep covers all 256 byte
values in every form, for the submit and delivery gate (check_shape), the matcher used
for ownership (url_match_key) and registration uniqueness (Settings)."""

from __future__ import annotations

import base64
import json

import httpx
import pytest
from conftest import AUTH, Clock, running
from pydantic import ValidationError

from deferred_broker.config import Settings, endpoint_for, url_match_key
from deferred_broker.providers.fake import FakeProvider
from deferred_broker.ssrf import WebhookURLError, check_shape
from deferred_broker.states import JobState
from deferred_broker.store import Job, Store
from deferred_broker.webhooks import WebhookQueue

TOKEN = "x" * 32
PARENT = "https://hooks.example.com"
BODY = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}


def key(label: str) -> str:
    return "whsec_" + base64.b64encode(label.encode().ljust(32, b"-")).decode()


PARENT_KEY, CHILD_KEY = key("parent"), key("child")
SETTINGS = Settings.from_env({"BROKER_API_TOKEN": TOKEN})


def spellings(byte: int) -> list[str]:
    """The byte percent-encoded in both hex cases and, unless it ends the path or
    separates segments, written literally (above 0x7F as that code point)."""
    forms = [f"%{byte:02x}", f"%{byte:02X}"]
    if chr(byte) not in "/?#":
        forms.append(chr(byte))
    return list(dict.fromkeys(forms))


def url_with(spelling: str) -> str:
    return f"{PARENT}/tenant/a{spelling}z/in"


def accepted(url: str) -> bool:
    try:
        check_shape(url, SETTINGS)
    except WebhookURLError:
        return False
    return True


SWEEP = {byte: {s: url_with(s) for s in spellings(byte)} for byte in range(256)}


def test_the_gate_and_the_matcher_agree_on_every_spelling():
    for byte, forms in SWEEP.items():
        for spelling, url in forms.items():
            assert accepted(url) == (url_match_key(url) is not None), (byte, spelling)


def test_every_byte_has_one_spelling_up_to_hex_case():
    for byte, forms in SWEEP.items():
        keys = {s: url_match_key(u) for s, u in forms.items() if accepted(u)}
        assert len({s.upper() for s in keys}) <= 1, (byte, sorted(keys))
        assert len(set(keys.values())) <= 1, (byte, sorted(keys))
        if chr(byte) in "/\\":
            assert keys == {}, byte  # a separator inside a segment has no spelling
        else:
            assert keys, byte


def test_different_bytes_never_share_a_key():
    owner: dict[object, int] = {}
    for byte, forms in SWEEP.items():
        for url in forms.values():
            match = url_match_key(url)
            if match is not None:
                assert owner.setdefault(match, byte) == byte, (byte, owner[match])


def registry(mapping: dict[str, str]) -> str:
    return json.dumps(mapping)


def settings_with(endpoints: str) -> Settings:
    return Settings.from_env({"BROKER_API_TOKEN": TOKEN, "BROKER_WEBHOOK_ENDPOINTS": endpoints})


def test_registration_accepts_exactly_the_gated_spellings_and_one_endpoint_per_byte():
    for byte, forms in SWEEP.items():
        good = []
        for spelling in forms:
            prefix = f"{PARENT}/tenant/a{spelling}z"
            try:
                settings_with(registry({PARENT: PARENT_KEY, prefix: CHILD_KEY}))
            except ValidationError:
                assert not accepted(url_with(spelling)), (byte, spelling)
                continue
            assert accepted(url_with(spelling)), (byte, spelling)
            good.append(prefix)
        if len(good) == 2:  # the two hex cases of one encoded byte
            with pytest.raises(ValidationError) as caught:
                settings_with(registry({good[0]: PARENT_KEY, good[1]: CHILD_KEY}))
            assert "same endpoint" in str(caught.value)


@pytest.mark.parametrize("path", ["/tenant//in", "/tenant/a%zz/in", "/tenant/a%4/in", "/t/a%"])
def test_an_empty_segment_or_a_stray_percent_has_no_spelling(path):
    assert not accepted(PARENT + path)
    assert url_match_key(PARENT + path) is None


def test_a_trailing_slash_names_the_same_path():
    assert url_match_key(f"{PARENT}/tenant/in/") == url_match_key(f"{PARENT}/tenant/in")


def test_ownership_follows_the_once_decoded_path_for_every_accepted_spelling():
    for forms in SWEEP.values():
        good = [s for s, u in forms.items() if accepted(u)]
        for registered in good:
            child = f"{PARENT}/tenant/a{registered}z"
            endpoints = settings_with(registry({PARENT: PARENT_KEY, child: CHILD_KEY}))
            for sent in good:
                owner = endpoint_for(url_with(sent), endpoints.webhook_endpoints)
                assert owner is not None and owner.prefix == child, (registered, sent)


class Capture:
    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return httpx.Response(200)


async def test_a_child_registered_with_a_literal_bracket_is_refused_at_startup(make_settings):
    clock = Clock()
    s = make_settings(BROKER_WEBHOOK_ENDPOINTS=registry({PARENT: PARENT_KEY}))
    providers = {"fake": FakeProvider(speed=1, clock=clock)}
    capture = Capture()
    async with running(
        s,
        providers=providers,
        clock=clock,
        webhook_client=httpx.AsyncClient(transport=httpx.MockTransport(capture)),
    ) as (client, app):
        url = f"{PARENT}/tenant/%5Bx%5D/in"
        response = await client.post("/jobs", json={**BODY, "webhook_url": url}, headers=AUTH)
        assert response.status_code == 202, response.text
        for _ in range(30):
            clock.advance(60)
            await app.state.poller.run_once()

    # A once-decoding receiver routes /tenant/[x] and /tenant/%5Bx%5D alike, so the
    # literal spelling would hand the queued parent event to the child: it is refused.
    # Were it accepted, the queued event must still not be sent.
    child = registry({PARENT: PARENT_KEY, f"{PARENT}/tenant/[x]": CHILD_KEY})
    try:
        delegated = make_settings(BROKER_WEBHOOK_ENDPOINTS=child)
    except ValidationError as exc:
        assert "'['" in str(exc)
        return
    store = Store(delegated.db_path)
    queue = WebhookQueue(
        store, delegated, httpx.AsyncClient(transport=httpx.MockTransport(capture)), clock=clock
    )
    clock.advance(1)
    await queue.run_once()
    store.close()
    assert capture.requests == []


@pytest.mark.parametrize(
    "path", ["/tenant/[x]/in", "/tenant/a b/in", "/tenant/café/in", "/tenant//in", "/t/a|b"]
)
async def test_a_webhook_url_without_its_one_spelling_is_refused_at_submit(make_settings, path):
    clock = Clock()
    s = make_settings(BROKER_WEBHOOK_ENDPOINTS=registry({PARENT: PARENT_KEY}))
    providers = {"fake": FakeProvider(speed=1, clock=clock)}
    async with running(s, providers=providers, clock=clock) as (client, app):
        response = await client.post(
            "/jobs", json={**BODY, "webhook_url": PARENT + path}, headers=AUTH
        )
        assert response.status_code == 422, response.text
        assert app.state.store._conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0] == 0


async def test_a_stored_url_with_a_literal_bracket_is_never_signed(make_settings):
    clock = Clock()
    s = make_settings(BROKER_WEBHOOK_ENDPOINTS=registry({PARENT: PARENT_KEY}))
    store = Store(s.db_path)
    store.insert_job(
        Job(
            "job_bracket",
            "fake",
            "fake-ok",
            "soonest",
            JobState.COMPLETED,
            clock(),
            clock(),
            None,
            clock(),
            1,
            256,
            None,
            f"{PARENT}/tenant/[x]/in",
            {},
            "r",
            {},
            None,
            None,
            webhook_endpoint=PARENT,
        )
    )
    capture = Capture()
    queue = WebhookQueue(
        store, s, httpx.AsyncClient(transport=httpx.MockTransport(capture)), clock=clock
    )
    queue.enqueue(store.get_job("job_bracket"), JobState.COMPLETED, None)
    await queue.run_once()
    assert capture.requests == []
    [delivery] = store.deliveries_for_job("job_bracket")
    assert delivery.delivered_at is None and "'['" in (delivery.last_error or "")
    store.close()
