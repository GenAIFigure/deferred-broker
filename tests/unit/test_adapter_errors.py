"""Create answers the broker cannot use, and how a failed create ends the turn."""

import httpx
import pytest
import respx
from conftest import AUTH, fixture, running
from pydantic import SecretStr

from deferred_broker.providers import http as vendor_http
from deferred_broker.providers.base import (
    ProviderError,
    TurnRequest,
    TurnStatus,
    handle_from_create,
)
from deferred_broker.providers.fake import RUN_FOR, FakeProvider
from deferred_broker.providers.google import GoogleProvider, StaticToken
from deferred_broker.providers.openai import OpenAIProvider
from deferred_broker.states import JobState

OPENAI = "https://openai.test/v1"
GOOGLE = "https://google.test/v1"
GOOGLE_ROOT = f"{GOOGLE}/projects/proj-1/locations/global/interactions"
KEY = SecretStr("sk-test-key-abcdefgh")
SECRET_TEXT = "sk-live-should-never-show-0123456789"


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr(vendor_http, "CREATE_BACKOFF_SECONDS", 0.0)


def openai() -> OpenAIProvider:
    return OpenAIProvider(KEY, base_url=OPENAI)


@respx.mock
async def test_openai_create_answer_without_id_is_outcome_unknown():
    respx.post(f"{OPENAI}/responses").respond(200, json={"status": "queued"})
    with pytest.raises(ProviderError) as info:
        await openai().submit(TurnRequest(model="gpt-6.2-astra", tier="2h", input="hi"))
    assert info.value.outcome_unknown
    assert "without an id" in info.value.message


@respx.mock
async def test_google_follow_up_answer_with_a_non_string_id_is_outcome_unknown():
    respx.post(GOOGLE_ROOT).respond(200, json={"id": 17, "status": "queued"})
    google = GoogleProvider("proj-1", StaticToken(SecretStr("ya29.t")), base_url=GOOGLE)
    with pytest.raises(ProviderError) as info:
        await google.continue_("v1_prev", TurnRequest(model="gemini-4-argon", tier="deferred"))
    assert info.value.outcome_unknown


def test_unparseable_create_answer_names_the_vendor_id_and_the_error_type():
    def broken(data):
        raise TypeError(f"secret detail {SECRET_TEXT}")

    with pytest.raises(ProviderError) as info:
        handle_from_create({"id": "resp_1"}, broken)
    assert info.value.outcome_unknown
    assert "resp_1" in info.value.message and "TypeError" in info.value.message
    assert SECRET_TEXT not in info.value.message


class Exploding(FakeProvider):
    """An adapter bug: create raises something other than ProviderError."""

    def __init__(self, clock) -> None:
        super().__init__(speed=1, clock=clock)
        self.explode = True

    async def submit(self, request):
        if self.explode:
            raise KeyError(SECRET_TEXT)
        return await super().submit(request)

    async def continue_(self, previous_vendor_id, request):
        raise RuntimeError(SECRET_TEXT)


async def test_unexpected_create_error_fails_the_job_at_once(make_settings, clock):
    vendor = Exploding(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (
        client,
        app,
    ):
        body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "2h"}
        headers = {**AUTH, "Idempotency-Key": "boom-1"}
        response = await client.post("/jobs", json=body, headers=headers)
        assert response.status_code == 502
        assert "KeyError" in response.text and "outcome unknown" in response.text
        assert SECRET_TEXT not in response.text
        [job] = app.state.store.list_jobs()
        assert job.job.state is JobState.FAILED
        assert "KeyError" in job.job.last_error and SECRET_TEXT not in job.job.last_error
        assert app.state.store.latest_turn(job.job.id).state is JobState.FAILED
        # Outcome unknown: the key stays bound to the failed job.
        repeat = await client.post("/jobs", json=body, headers=headers)
        assert repeat.status_code == 200 and repeat.json()["id"] == job.job.id


async def test_unexpected_follow_up_error_fails_only_the_new_turn(make_settings, clock):
    vendor = Exploding(clock)
    vendor.explode = False
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (
        client,
        app,
    ):
        body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
        job_id = (await client.post("/jobs", json=body, headers=AUTH)).json()["id"]
        for _ in range(12):
            clock.advance(RUN_FOR / 2)
            await app.state.poller.run_once()
        url = f"/jobs/{job_id}/continue"
        response = await client.post(url, json={"after_turn": 1, "input": "more"}, headers=AUTH)
        assert response.status_code == 502
        assert "RuntimeError" in response.text and SECRET_TEXT not in response.text
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        assert view["state"] == "completed"
        assert [t["state"] for t in view["turns"]] == ["completed", "failed"]


@respx.mock
async def test_openai_create_without_id_through_the_api(make_settings, clock):
    respx.post(f"{OPENAI}/responses").respond(200, json={"object": "response"})
    async with running(make_settings(), providers={"openai": openai()}, clock=clock) as (
        client,
        app,
    ):
        body = {"provider": "openai", "model": "gpt-6.2-astra", "input": "hi", "tier": "soonest"}
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 502
        [job] = app.state.store.list_jobs()
        assert job.job.state is JobState.FAILED and "without an id" in job.job.last_error
        assert app.state.store.latest_turn(job.job.id).state is JobState.FAILED


@respx.mock
async def test_vendor_429_after_retries_is_429_and_releases_the_key(make_settings, clock):
    error = {"error": {"code": "rate_limit_exceeded", "message": "queue is full"}}
    route = respx.post(f"{OPENAI}/responses").mock(
        side_effect=[httpx.Response(429, json=error)] * vendor_http.CREATE_ATTEMPTS
        + [httpx.Response(200, json=fixture("openai/derived_create_queued.json"))]
    )
    async with running(make_settings(), providers={"openai": openai()}, clock=clock) as (
        client,
        app,
    ):
        body = {"provider": "openai", "model": "gpt-6.2-astra", "input": "hi", "tier": "soonest"}
        headers = {**AUTH, "Idempotency-Key": "rate-1"}
        response = await client.post("/jobs", json=body, headers=headers)
        assert response.status_code == 429
        assert "queue or rate limit is full; retry later" in response.text
        assert route.call_count == vendor_http.CREATE_ATTEMPTS
        [failed] = app.state.store.list_jobs()
        assert failed.job.state is JobState.FAILED and failed.job.idempotency_key is None

        retry = await client.post("/jobs", json=body, headers=headers)
        assert retry.status_code == 202 and retry.json()["id"] != failed.job.id
        assert app.state.store.get_job(retry.json()["id"]).idempotency_key == "rate-1"


class Unknown(FakeProvider):
    async def submit(self, request):
        raise ProviderError("create outcome unknown", outcome_unknown=True, status_code=None)


async def test_unknown_create_outcome_keeps_the_idempotency_key(make_settings, clock):
    async with running(make_settings(), providers={"fake": Unknown(clock=clock)}, clock=clock) as (
        client,
        app,
    ):
        body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "2h"}
        headers = {**AUTH, "Idempotency-Key": "order-18"}
        assert (await client.post("/jobs", json=body, headers=headers)).status_code == 502
        [job] = app.state.store.list_jobs()
        assert job.job.idempotency_key == "order-18"
        repeat = await client.post("/jobs", json=body, headers=headers)
        assert repeat.status_code == 200 and repeat.json()["id"] == job.job.id


def test_status_type_is_unchanged_by_handle_from_create():
    handle = handle_from_create(
        {"id": "v1_x", "status": "queued"}, lambda d: TurnStatus(JobState.QUEUED, "queued")
    )
    assert handle.vendor_id == "v1_x" and handle.status.state is JobState.QUEUED


async def test_create_answer_that_is_not_json_is_outcome_unknown():
    import httpx

    from deferred_broker.providers import http as vendor_http
    from deferred_broker.providers.base import ProviderError

    def answer(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="<html>gateway</html>")

    async with httpx.AsyncClient(transport=httpx.MockTransport(answer)) as client:
        try:
            await vendor_http.create(client, "https://vendor.example/create", {}, {})
        except ProviderError as exc:
            assert exc.outcome_unknown
            assert "outcome unknown" in exc.message
        else:
            raise AssertionError("expected ProviderError")
        try:
            await vendor_http.get(client, "https://vendor.example/item", {})
        except ProviderError as exc:
            assert not exc.outcome_unknown
        else:
            raise AssertionError("expected ProviderError")
