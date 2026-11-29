"""POST /continue: one caller decision starts one vendor turn (after_turn, Idempotency-Key,
the reservation before the vendor call), and the Google resume max_output_tokens rule."""

from __future__ import annotations

import asyncio

from conftest import AUTH, running

from deferred_broker.providers.base import ProviderError, TurnHandle, TurnStatus, Usage
from deferred_broker.providers.fake import RUN_FOR, FakeProvider
from deferred_broker.states import JobState


async def drive(app, clock, seconds: float = 6 * RUN_FOR, step: float = 30) -> None:
    for _ in range(int(seconds / step)):
        clock.advance(step)
        await app.state.poller.run_once()


class Vendor(FakeProvider):
    """Follow-up creates complete at once (after a short await), wait on a gate, or fail."""

    def __init__(self, clock) -> None:
        super().__init__(speed=1, clock=clock)
        self.gate = asyncio.Event()
        self.gate.set()
        self.error: ProviderError | None = None
        self.previous: list[str] = []

    async def continue_(self, previous_vendor_id, request):
        self.previous.append(previous_vendor_id)
        await asyncio.sleep(0.01)
        await self.gate.wait()
        if self.error is not None:
            raise self.error
        vendor_id = self._new_id(request, "text")
        usage = Usage(input_tokens=10, output_tokens=5)
        return TurnHandle(vendor_id, TurnStatus(JobState.COMPLETED, "completed", "out", usage))


async def completed_job(client, app, clock) -> str:
    body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
    job_id = (await client.post("/jobs", json=body, headers=AUTH)).json()["id"]
    await drive(app, clock)
    assert app.state.store.get_job(job_id).state is JobState.COMPLETED
    return job_id


async def test_overlapping_identical_continues_start_one_turn(make_settings, clock):
    # Two overlapping identical continues: the vendor completes each create at once, so
    # after the first continue the job is continuable again when the second one gets the
    # lock.
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        job_id = await completed_job(client, app, clock)
        url = f"/jobs/{job_id}/continue"
        same = {"after_turn": 1, "input": "same"}
        first, second = await asyncio.gather(
            client.post(url, json=same, headers=AUTH),
            client.post(url, json=same, headers=AUTH),
        )
        assert sorted([first.status_code, second.status_code]) == [202, 409]
        stale = first if first.status_code == 409 else second
        assert "the latest is turn 2" in stale.text and "after_turn 2" in stale.text
        turns = app.state.store.turns_for_job(job_id)
        assert [(t.seq, t.state) for t in turns] == [
            (1, JobState.COMPLETED),
            (2, JobState.COMPLETED),
        ]
        assert vendor.previous == [turns[0].vendor_id]


async def test_after_turn_is_required_and_checked_against_the_latest_turn(make_settings, clock):
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        job_id = await completed_job(client, app, clock)
        url = f"/jobs/{job_id}/continue"
        missing = await client.post(url, json={"input": "x"}, headers=AUTH)
        assert missing.status_code == 422 and "after_turn" in missing.text
        for after in (0, -1):
            response = await client.post(
                url, json={"after_turn": after, "input": "x"}, headers=AUTH
            )
            assert response.status_code == 422
        ahead = await client.post(url, json={"after_turn": 2, "input": "x"}, headers=AUTH)
        assert ahead.status_code == 409 and "the latest is turn 1 (completed)" in ahead.text
        too_long = {**AUTH, "Idempotency-Key": "k" * 256}
        response = await client.post(url, json={"after_turn": 1, "input": "x"}, headers=too_long)
        assert response.status_code == 422 and "Idempotency-Key" in response.text
        assert vendor.previous == []
        assert len(app.state.store.turns_for_job(job_id)) == 1


async def test_the_reservation_is_written_before_the_vendor_call(make_settings, clock):
    vendor = Vendor(clock)
    vendor.gate.clear()
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        job_id = await completed_job(client, app, clock)
        headers = {**AUTH, "Idempotency-Key": "answer-1"}
        url = f"/jobs/{job_id}/continue"
        pending = asyncio.create_task(
            client.post(url, json={"after_turn": 1, "input": "x"}, headers=headers)
        )
        while not vendor.previous:
            await asyncio.sleep(0)
        reserved = app.state.store.latest_turn(job_id)
        assert (reserved.seq, reserved.state) == (2, JobState.SUBMITTING)
        assert (reserved.idempotency_key, reserved.after_seq) == ("answer-1", 1)
        assert reserved.request_hash is not None and len(reserved.request_hash) == 64
        vendor.gate.set()
        assert (await pending).status_code == 202


async def test_a_repeated_key_replays_without_a_vendor_call_also_while_in_flight(
    make_settings, clock
):
    vendor = Vendor(clock)
    vendor.gate.clear()
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        job_id = await completed_job(client, app, clock)
        url = f"/jobs/{job_id}/continue"
        headers = {**AUTH, "Idempotency-Key": "answer-1"}
        body = {"after_turn": 1, "input": "x"}
        first = asyncio.create_task(client.post(url, json=body, headers=headers))
        while not vendor.previous:
            await asyncio.sleep(0)
        repeat = asyncio.create_task(client.post(url, json=body, headers=headers))
        await asyncio.sleep(0.05)
        assert not repeat.done()  # it waits for the first one's lock
        vendor.gate.set()
        accepted, replayed = await first, await repeat
        assert accepted.status_code == 202 and replayed.status_code == 200
        assert replayed.json()["turns"] == accepted.json()["turns"]
        assert len(vendor.previous) == 1
        # Later, with the job moved on, the same key still replays.
        await drive(app, clock)
        again = await client.post(url, json=body, headers=headers)
        assert again.status_code == 200 and len(again.json()["turns"]) == 2
        assert len(vendor.previous) == 1


async def test_a_key_with_another_body_or_after_turn_is_422(make_settings, clock):
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        job_id = await completed_job(client, app, clock)
        url = f"/jobs/{job_id}/continue"
        headers = {**AUTH, "Idempotency-Key": "answer-1"}
        ok = await client.post(url, json={"after_turn": 1, "input": "x"}, headers=headers)
        assert ok.status_code == 202
        for body in (
            {"after_turn": 1, "input": "y"},
            {"after_turn": 2, "input": "x"},
            {"after_turn": 1, "input": "x", "max_output_tokens": 10},
        ):
            response = await client.post(url, json=body, headers=headers)
            assert response.status_code == 422, body
            assert "different after_turn or body" in response.text
        assert len(vendor.previous) == 1
        # Keys belong to one job: another job can use the same key.
        other = await completed_job(client, app, clock)
        response = await client.post(
            f"/jobs/{other}/continue", json={"after_turn": 1, "input": "x"}, headers=headers
        )
        assert response.status_code == 202 and len(vendor.previous) == 2


async def test_an_unknown_outcome_keeps_the_reservation_and_needs_a_conscious_retry(
    make_settings, clock
):
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        store = app.state.store
        job_id = await completed_job(client, app, clock)
        first_vendor_id = store.latest_turn(job_id).vendor_id
        url = f"/jobs/{job_id}/continue"
        headers = {**AUTH, "Idempotency-Key": "answer-1"}
        body = {"after_turn": 1, "input": "x"}
        vendor.error = ProviderError("create outcome unknown (timeout)", outcome_unknown=True)
        failed = await client.post(url, json=body, headers=headers)
        assert failed.status_code == 502
        assert "outcome of turn 2 is unknown" in failed.text and "after_turn 2" in failed.text
        turn = store.latest_turn(job_id)
        assert (turn.seq, turn.state, turn.vendor_id) == (2, JobState.FAILED, None)
        assert turn.error.startswith("the outcome of turn 2 is unknown")
        assert "create outcome unknown (timeout)" in turn.error
        job = store.get_job(job_id)
        assert job.state is JobState.COMPLETED and job.last_error == turn.error

        vendor.error = None
        # A blind retry of the same request: stale without the key, replayed with it.
        stale = await client.post(url, json=body, headers=AUTH)
        assert stale.status_code == 409 and "the latest is turn 2 (failed)" in stale.text
        replay = await client.post(url, json=body, headers=headers)
        assert replay.status_code == 409 and "nothing was sent again" in replay.text
        assert "after_turn 2 with a new Idempotency-Key" in replay.text
        assert len(vendor.previous) == 1

        # The caller names the failed turn and accepts that the vendor may have started it:
        # the vendor chains on the last turn it accepted.
        retry = {"after_turn": 2, "input": "x", "accept_unknown_outcome": True}
        again = await client.post(url, json=retry, headers={**AUTH, "Idempotency-Key": "answer-2"})
        assert again.status_code == 202
        assert [t["state"] for t in again.json()["turns"]] == ["completed", "failed", "completed"]
        assert again.json()["last_error"] is None
        assert vendor.previous == [first_vendor_id, first_vendor_id]


async def test_a_refusal_is_recorded_as_refused_and_also_needs_the_failed_turn(
    make_settings, clock
):
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        job_id = await completed_job(client, app, clock)
        url = f"/jobs/{job_id}/continue"
        vendor.error = ProviderError("create failed, HTTP 400: bad input", status_code=400)
        refused = await client.post(url, json={"after_turn": 1, "input": "x"}, headers=AUTH)
        assert refused.status_code == 422
        assert "vendor rejected the request" in refused.text
        assert "the vendor refused turn 2, so it started nothing" in refused.text
        turn = app.state.store.latest_turn(job_id)
        assert turn.state is JobState.FAILED and "bad input" in turn.error
        assert turn.error.startswith("the vendor refused turn 2")
        vendor.error = None
        stale = await client.post(url, json={"after_turn": 1, "input": "x"}, headers=AUTH)
        assert stale.status_code == 409
        again = await client.post(url, json={"after_turn": 2, "input": "x"}, headers=AUTH)
        assert again.status_code == 202


# Google resume of requires_continuation: max_output_tokens against the generated count


class Resuming:
    """Google-shaped stub: every turn stops in requires_continuation with ``usage``."""

    name = "google"
    tiers = ("standard", "deferred")
    supports_followups = True
    time_scale = 1.0

    def __init__(self, usage: Usage | None) -> None:
        self.usage = usage
        self.sent: list[int | None] = []

    def check_vendor_options(self, options):
        return None

    async def submit(self, request):
        self.sent.append(request.max_output_tokens)
        return TurnHandle(f"v1_{len(self.sent)}", TurnStatus(JobState.QUEUED, "queued"))

    async def continue_(self, previous_vendor_id, request):
        assert request.continuation_token == "tok"
        return await self.submit(request)

    async def fetch(self, vendor_id):
        return TurnStatus(
            JobState.REQUIRES_CONTINUATION,
            "requires_continuation",
            usage=self.usage,
            continuation_token="tok",
        )

    async def cancel(self, vendor_id):
        raise NotImplementedError

    async def aclose(self) -> None:
        return None


async def stopped_job(client, app, clock, **extra) -> str:
    body = {
        "provider": "google",
        "model": "gemini-4-argon",
        "input": "hi",
        "tier": "deferred",
        **extra,
    }
    response = await client.post("/jobs", json=body, headers=AUTH)
    assert response.status_code == 202, response.text
    job_id = response.json()["id"]
    turn = app.state.store.latest_turn(job_id)
    app.state.store.update_turn(turn.id, next_poll_at=clock())
    await app.state.poller.run_once()
    assert app.state.store.get_job(job_id).state is JobState.REQUIRES_CONTINUATION
    return job_id


def google_settings(make_settings):
    return make_settings(BROKER_FAKE_ENABLED="false")


async def test_resume_at_the_cap_is_allowed_when_fewer_tokens_were_generated(make_settings, clock):
    # The first turn used the cap (4096) but generated 100 tokens: a resume at the cap is
    # higher than the tokens generated so far, so it is valid.
    vendor = Resuming(Usage(input_tokens=10, output_tokens=100))
    async with running(
        google_settings(make_settings), providers={"google": vendor}, clock=clock
    ) as (
        client,
        app,
    ):
        job_id = await stopped_job(client, app, clock)
        response = await client.post(
            f"/jobs/{job_id}/continue", json={"after_turn": 1}, headers=AUTH
        )
        assert response.status_code == 202, response.text
        assert vendor.sent == [4096, 4096]


async def test_an_explicit_resume_value_must_exceed_the_generated_tokens(make_settings, clock):
    vendor = Resuming(Usage(input_tokens=10, output_tokens=60, thinking_tokens=40))
    async with running(
        google_settings(make_settings), providers={"google": vendor}, clock=clock
    ) as (
        client,
        app,
    ):
        job_id = await stopped_job(client, app, clock, max_output_tokens=1000)
        url = f"/jobs/{job_id}/continue"
        for value in (50, 100):  # 60 output plus 40 thinking tokens were generated
            response = await client.post(
                url, json={"after_turn": 1, "max_output_tokens": value}, headers=AUTH
            )
            assert response.status_code == 422, value
            assert "higher than the 100 tokens the previous turn generated" in response.text
            assert "send at least 101" in response.text
        assert vendor.sent == [1000]
        ok = await client.post(url, json={"after_turn": 1, "max_output_tokens": 101}, headers=AUTH)
        assert ok.status_code == 202 and vendor.sent == [1000, 101]


async def test_resume_refused_when_the_generated_tokens_reach_the_cap(make_settings, clock):
    vendor = Resuming(Usage(input_tokens=10, output_tokens=4096))
    async with running(
        google_settings(make_settings), providers={"google": vendor}, clock=clock
    ) as (
        client,
        app,
    ):
        job_id = await stopped_job(client, app, clock)
        url = f"/jobs/{job_id}/continue"
        default = await client.post(url, json={"after_turn": 1}, headers=AUTH)
        assert default.status_code == 409
        assert "higher than the 4096 tokens the previous turn generated" in default.text
        assert "raise BROKER_MAX_OUTPUT_TOKENS" in default.text
        explicit = await client.post(
            url, json={"after_turn": 1, "max_output_tokens": 4096}, headers=AUTH
        )
        assert explicit.status_code == 422
        assert "needs a higher BROKER_MAX_OUTPUT_TOKENS (now 4096)" in explicit.text
        assert vendor.sent == [4096]


async def test_without_a_token_count_the_previous_maximum_is_the_bound(make_settings, clock):
    vendor = Resuming(None)
    async with running(
        google_settings(make_settings), providers={"google": vendor}, clock=clock
    ) as (
        client,
        app,
    ):
        job_id = await stopped_job(client, app, clock, max_output_tokens=1000)
        url = f"/jobs/{job_id}/continue"
        low = await client.post(
            url, json={"after_turn": 1, "max_output_tokens": 1000}, headers=AUTH
        )
        assert low.status_code == 422
        assert "reported no token count for that turn" in low.text
        assert "send at least 1001" in low.text
        doubled = await client.post(url, json={"after_turn": 1}, headers=AUTH)
        assert doubled.status_code == 202 and vendor.sent == [1000, 2000]
