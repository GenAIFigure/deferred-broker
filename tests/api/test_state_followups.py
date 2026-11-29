"""A refused create is counted as unbilled, a list cursor holding a huge number is 422,
and an inbound event that arrives before its turn's vendor id is known is not kept as
seen, so a repeat of it still asks for the fetch."""

from __future__ import annotations

import asyncio
import base64
import json

import pytest
from conftest import AUTH, running

from deferred_broker.pricing import USAGE_UNBILLED, USAGE_UNCOUNTED
from deferred_broker.providers.base import ProviderError, TurnHandle, TurnStatus
from deferred_broker.providers.fake import RUN_FOR, FakeProvider
from deferred_broker.states import JobState
from deferred_broker.store import Store
from deferred_broker.webhooks import sign

BODY = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
REFUSED = ProviderError("create failed, HTTP 400: bad request", status_code=400)
UNKNOWN = ProviderError("create outcome unknown (timeout)", outcome_unknown=True)
SECRET = "whsec_" + base64.b64encode(b"state-followups-secret-0123456789").decode()


class Vendor(FakeProvider):
    """Creates fail with ``error`` when it is set, or wait on ``gate`` when it is clear."""

    def __init__(self, clock) -> None:
        super().__init__(speed=1, clock=clock)
        self.error: ProviderError | None = None
        self.gate = asyncio.Event()
        self.gate.set()
        self.entered = asyncio.Event()

    async def _create(self) -> None:
        self.entered.set()
        await self.gate.wait()
        if self.error is not None:
            raise self.error

    async def submit(self, request):
        await self._create()
        return await super().submit(request)

    async def continue_(self, previous_vendor_id, request):
        await self._create()
        return await super().continue_(previous_vendor_id, request)


async def completed_job(client, app, clock) -> str:
    job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
    for _ in range(int(6 * RUN_FOR / 30)):
        clock.advance(30)
        await app.state.poller.run_once()
    assert app.state.store.get_job(job_id).state is JobState.COMPLETED
    return job_id


async def unconfirmed(client) -> dict:
    [group] = (await client.get("/savings", headers=AUTH)).json()["unconfirmed"]
    assert (group["provider"], group["tier"]) == ("fake", "soonest")
    return group


# A refused create is unbilled


@pytest.mark.parametrize(("error", "billing"), [(REFUSED, "unbilled"), (UNKNOWN, "unconfirmed")])
async def test_a_refused_first_create_is_counted_as_unbilled(make_settings, clock, error, billing):
    """The vendor answered 4xx to the create, so it started nothing. The failed turn was
    counted as unconfirmed with an unknown cost; it is unbilled now: /savings counts it
    under unbilled_turns and the turn shows zero cost. A failure whose outcome is unknown
    stays unconfirmed: the vendor may have started and billed it."""
    vendor = Vendor(clock)
    vendor.error = error
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        response = await client.post("/jobs", json=BODY, headers=AUTH)
        assert response.status_code in (422, 502)
        [summary] = app.state.store.list_jobs()
        view = (await client.get(f"/jobs/{summary.job.id}", headers=AUTH)).json()
        [turn] = view["turns"]
        assert turn["state"] == "failed" and turn["billing"] == billing
        group = await unconfirmed(client)
        if billing == "unbilled":
            assert app.state.store.latest_turn(summary.job.id).usage_basis == USAGE_UNBILLED
            assert turn["cost"]["standard_cost_usd"] == "0.000000"
            assert turn["cost"]["tier_cost_usd"] == "0.000000"
            assert (group["unbilled_turns"], group["unconfirmed_turns"]) == (1, 0)
        else:
            assert turn["cost"]["standard_cost_usd"] is None
            assert (group["unbilled_turns"], group["unconfirmed_turns"]) == (0, 1)


@pytest.mark.parametrize(("error", "billing"), [(REFUSED, "unbilled"), (UNKNOWN, "unconfirmed")])
async def test_a_refused_follow_up_create_is_counted_as_unbilled(
    make_settings, clock, error, billing
):
    """The same for /continue: a follow-up the vendor refused is unbilled, one whose
    outcome is unknown stays unconfirmed. The completed first turn stays in the totals."""
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        job_id = await completed_job(client, app, clock)
        vendor.error = error
        response = await client.post(
            f"/jobs/{job_id}/continue", json={"after_turn": 1, "input": "x"}, headers=AUTH
        )
        assert response.status_code in (422, 502)
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        failed = view["turns"][-1]
        assert (failed["seq"], failed["state"], failed["billing"]) == (2, "failed", billing)
        group = await unconfirmed(client)
        expected = (1, 0) if billing == "unbilled" else (0, 1)
        assert (group["unbilled_turns"], group["unconfirmed_turns"]) == expected
        if billing == "unbilled":
            assert failed["cost"]["tier_cost_usd"] == "0.000000"
        [totals] = (await client.get("/savings", headers=AUTH)).json()["totals"]
        assert totals["turns"] == 1


async def test_an_interrupted_follow_up_create_stays_unconfirmed(make_settings, clock):
    """A follow-up whose request was cancelled during the create has an unknown outcome:
    it is not counted as unbilled."""
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        job_id = await completed_job(client, app, clock)
        vendor.gate.clear()
        vendor.entered.clear()
        task = asyncio.create_task(
            client.post(
                f"/jobs/{job_id}/continue", json={"after_turn": 1, "input": "x"}, headers=AUTH
            )
        )
        await vendor.entered.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        vendor.gate.set()
        turn = app.state.store.latest_turn(job_id)
        # Token counts unknown: an unconfirmed turn without money, never a legacy one.
        assert (turn.state, turn.usage_basis) == (JobState.FAILED, USAGE_UNCOUNTED)
        group = await unconfirmed(client)
        assert (group["unbilled_turns"], group["unconfirmed_turns"]) == (0, 1)


# List cursors


def cursor(raw: str) -> str:
    return base64.urlsafe_b64encode(raw.encode()).decode().rstrip("=")


async def test_a_cursor_holding_a_huge_number_is_422(make_settings, clock):
    """A cursor whose time is an integer too large for a float raised an uncaught
    OverflowError in GET /jobs and GET /jobs/{id}/deliveries. It is 422 "invalid cursor"
    like any other bad cursor; so is one whose time is not finite."""
    providers = {"fake": FakeProvider(speed=1, clock=clock)}
    async with running(make_settings(), providers=providers, clock=clock) as (client, _):
        job_id = (await client.post("/jobs", json=BODY, headers=AUTH)).json()["id"]
        huge = cursor("[1" + "0" * 309 + ',"x"]')
        assert len(huge) <= 512  # inside the length limit, so it reaches the decoder
        for bad in (huge, cursor('[1e400,"x"]'), cursor('[NaN,"x"]')):
            for url in ("/jobs", f"/jobs/{job_id}/deliveries"):
                response = await client.get(url, params={"cursor": bad}, headers=AUTH)
                assert response.status_code == 422, (url, response.text)
                assert response.json()["detail"] == "invalid cursor"
        assert (await client.get("/jobs", headers=AUTH)).status_code == 200


# Inbound event before the vendor id is known


class SlowCreate:
    """OpenAI-shaped stub whose create waits on a gate; fetches are counted."""

    name = "openai"
    tiers = ("soonest", "2h", "8h")
    supports_followups = True
    time_scale = 1.0

    def __init__(self) -> None:
        self.gate = asyncio.Event()
        self.entered = asyncio.Event()
        self.fetches = 0

    def check_vendor_options(self, options):
        return None

    async def submit(self, request):
        self.entered.set()
        await self.gate.wait()
        return TurnHandle("resp_early", TurnStatus(JobState.QUEUED, "queued"))

    async def fetch(self, vendor_id):
        self.fetches += 1
        return TurnStatus(JobState.IN_PROGRESS, "in_progress")

    async def cancel(self, vendor_id):
        raise NotImplementedError

    async def continue_(self, previous_vendor_id, request):
        raise NotImplementedError

    async def aclose(self) -> None:
        return None


def delivery(ts: float, msg_id: str = "wh_early") -> tuple[bytes, dict[str, str]]:
    body = json.dumps({"type": "response.completed", "data": {"id": "resp_early"}}).encode()
    stamp = int(ts)
    return body, {
        "webhook-id": msg_id,
        "webhook-timestamp": str(stamp),
        "webhook-signature": sign(SECRET, msg_id, stamp, body),
        "content-type": "application/json",
    }


async def test_an_event_before_the_vendor_id_is_known_still_counts_on_a_repeat(
    make_settings, clock
):
    """The event arrives while the create that returns its response id is still in
    flight: no turn has that vendor id yet, so the event is ignored. Its webhook-id was
    kept anyway, so a repeat of the same delivery once the id was recorded was answered
    duplicate and the fetch waited for the first scheduled poll. Only an event that
    matched a turn is kept as seen now: the repeat asks for the fetch, and a further
    repeat is a duplicate."""
    vendor = SlowCreate()
    settings = make_settings(OPENAI_WEBHOOK_SECRET=SECRET, BROKER_FAKE_ENABLED="false")
    async with running(settings, providers={"openai": vendor}, clock=clock) as (client, app):
        store: Store = app.state.store
        body = {"provider": "openai", "model": "gpt-6.2-sol", "input": "hi", "tier": "8h"}
        create = asyncio.create_task(client.post("/jobs", json=body, headers=AUTH))
        await vendor.entered.wait()
        event, headers = delivery(clock())
        early = await client.post("/webhooks/openai", content=event, headers=headers)
        assert early.json() == {"status": "ignored"}
        vendor.gate.set()
        created = await create
        assert created.status_code == 202, created.text
        turn = store.latest_turn(created.json()["id"])
        assert turn.vendor_id == "resp_early" and turn.next_poll_at > clock()

        repeat = await client.post("/webhooks/openai", content=event, headers=headers)
        assert repeat.json() == {"status": "scheduled"}
        assert store.get_turn(turn.id).next_poll_at <= clock()
        assert await app.state.poller.run_once() == 1 and vendor.fetches == 1
        again = await client.post("/webhooks/openai", content=event, headers=headers)
        assert again.json() == {"status": "duplicate"}
