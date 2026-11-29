"""POST /continue names the turn the request reserved, in the first answer and in every
replay: ``continuation`` holds its seq, its state and the turn itself, read by seq, so a
replay after later turns still shows the outcome of its own turn."""

from __future__ import annotations

from conftest import AUTH, running

from deferred_broker.api import JOB_VIEW_TURNS
from deferred_broker.providers.base import TurnHandle, TurnStatus, Usage
from deferred_broker.providers.fake import RUN_FOR, FakeProvider
from deferred_broker.states import JobState


class Vendor(FakeProvider):
    """Follow-up creates complete at once, with an answer that names the input."""

    def __init__(self, clock) -> None:
        super().__init__(speed=1, clock=clock)
        self.creates = 0

    async def continue_(self, previous_vendor_id, request):
        self.creates += 1
        vendor_id = self._new_id(request, "text")
        usage = Usage(input_tokens=10, output_tokens=5)
        status = TurnStatus(JobState.COMPLETED, "completed", f"answer to {request.input}", usage)
        return TurnHandle(vendor_id, status)


async def completed_job(client, app, clock) -> str:
    body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
    job_id = (await client.post("/jobs", json=body, headers=AUTH)).json()["id"]
    for _ in range(int(6 * RUN_FOR / 30)):
        clock.advance(30)
        await app.state.poller.run_once()
    assert app.state.store.get_job(job_id).state is JobState.COMPLETED
    return job_id


async def post(client, job_id: str, after: int, text: str, key: str | None = None):
    headers = AUTH if key is None else {**AUTH, "Idempotency-Key": key}
    body = {"after_turn": after, "input": text}
    return await client.post(f"/jobs/{job_id}/continue", json=body, headers=headers)


async def test_a_replay_names_its_own_turn_after_a_successor(make_settings, clock):
    """Turn 2 completes with key A, then turn 3 with key B. A replay of key A answered 200
    with the current job view, whose latest result is turn 3, as if that were the answer
    to A. The answer now carries the turn that key A reserved: seq 2 and its output."""
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        job_id = await completed_job(client, app, clock)
        first = await post(client, job_id, 1, "two", "key-a")
        assert first.status_code == 202, first.text
        reserved = first.json()["continuation"]
        assert (reserved["seq"], reserved["state"]) == (2, "completed")
        assert reserved["turn"]["seq"] == 2
        assert reserved["turn"]["output_text"] == "answer to two"

        second = await post(client, job_id, 2, "three", "key-b")
        assert second.status_code == 202
        assert second.json()["continuation"]["seq"] == 3

        replay = await post(client, job_id, 1, "two", "key-a")
        assert replay.status_code == 200
        body = replay.json()
        # The job view stays current; the continuation is the answer to this request.
        assert body["turns"][-1]["seq"] == 3
        assert body["turns"][-1]["output_text"] == "answer to three"
        assert body["continuation"] == reserved
        assert vendor.creates == 2


async def test_a_replay_names_its_own_turn_after_it_left_the_job_detail(make_settings, clock):
    """Job detail shows the latest 20 turns. After more than 20 later turns, a replay that
    answered with the job view did not contain the reserved turn at all. The
    continuation is read by seq and still holds it."""
    vendor = Vendor(clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (client, app):
        job_id = await completed_job(client, app, clock)
        first = await post(client, job_id, 1, "two", "key-a")
        assert first.status_code == 202
        latest = 2
        for n in range(JOB_VIEW_TURNS + 1):
            response = await post(client, job_id, latest, f"later {n}")
            assert response.status_code == 202, response.text
            latest += 1
            assert response.json()["turns"][-1]["seq"] == latest
        assert latest == JOB_VIEW_TURNS + 3

        replay = await post(client, job_id, 1, "two", "key-a")
        assert replay.status_code == 200
        body = replay.json()
        assert 2 not in [t["seq"] for t in body["turns"]]
        assert body["turn_count"] == latest
        assert body["continuation"]["seq"] == 2
        assert body["continuation"]["turn"]["output_text"] == "answer to two"
        assert body["continuation"] == first.json()["continuation"]
        assert vendor.creates == JOB_VIEW_TURNS + 2
