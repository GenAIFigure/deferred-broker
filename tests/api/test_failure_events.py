"""Every job that ends failed gets its job.failed webhook, written with the failure:
a refused or unknown initial create, and the startup sweep of interrupted submits."""

from __future__ import annotations

import json

import httpx
import pytest
from conftest import AUTH, Clock, running

from deferred_broker.poller import SUBMIT_UNKNOWN
from deferred_broker.providers.base import ProviderError
from deferred_broker.providers.fake import FakeProvider
from deferred_broker.states import JobState
from deferred_broker.store import Job, Store

HOOK = "https://hooks.example.com/broker"
KEY = "whsec_c2VjcmV0c2VjcmV0c2VjcmV0c2VjcmV0"


def hook_settings(make_settings):
    return make_settings(BROKER_WEBHOOK_ENDPOINTS=json.dumps({"https://hooks.example.com": KEY}))


class FailingSubmit(FakeProvider):
    def __init__(self, clock, error: ProviderError) -> None:
        super().__init__(speed=1, clock=clock)
        self.error = error

    async def submit(self, request):
        raise self.error


def body(webhook: bool = True) -> dict:
    out = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
    if webhook:
        out["webhook_url"] = HOOK
    return out


@pytest.mark.parametrize(
    ("error", "status"),
    [
        (ProviderError("create failed, HTTP 400: bad", status_code=400), 422),
        (ProviderError("create outcome unknown", outcome_unknown=True), 502),
    ],
)
async def test_a_failed_initial_create_queues_job_failed(make_settings, clock, error, status):
    received: list[httpx.Request] = []

    def hook(request: httpx.Request) -> httpx.Response:
        received.append(request)
        return httpx.Response(200)

    vendor = FailingSubmit(clock, error)
    async with running(
        hook_settings(make_settings),
        providers={"fake": vendor},
        clock=clock,
        webhook_client=httpx.AsyncClient(transport=httpx.MockTransport(hook)),
    ) as (client, app):
        response = await client.post("/jobs", json=body(), headers=AUTH)
        assert response.status_code == status
        store: Store = app.state.store
        [summary] = store.list_jobs()
        job = summary.job
        assert job.state is JobState.FAILED
        [delivery] = store.deliveries_for_job(job.id)
        assert (delivery.event_type, delivery.state) == ("job.failed", "pending")
        payload = json.loads(delivery.payload)
        assert payload["state"] == "failed" and payload["summary"]["error"] == job.last_error
        assert payload["summary"]["turns"] == 1
        await app.state.webhooks.run_once()
        assert [json.loads(r.content)["type"] for r in received] == ["job.failed"]


async def test_no_event_without_a_webhook_url(make_settings, clock):
    vendor = FailingSubmit(clock, ProviderError("HTTP 400", status_code=400))
    async with running(hook_settings(make_settings), providers={"fake": vendor}, clock=clock) as (
        client,
        app,
    ):
        assert (
            await client.post("/jobs", json=body(webhook=False), headers=AUTH)
        ).status_code == 422
        assert app.state.store.count_pending_deliveries() == 0


async def test_the_startup_sweep_queues_job_failed_once(make_settings):
    clock = Clock()
    settings = hook_settings(make_settings)
    async with running(
        settings, providers={"fake": FakeProvider(speed=1, clock=clock)}, clock=clock
    ) as (
        client,
        app,
    ):
        store: Store = app.state.store
        job_id = (await client.post("/jobs", json=body(), headers=AUTH)).json()["id"]
        # As a stop during the vendor create leaves the job: submitting, no vendor id.
        with store.transaction():
            store._conn.execute("UPDATE jobs SET state = 'submitting' WHERE id = ?", (job_id,))
            store._conn.execute(
                "UPDATE turns SET state = 'submitting', vendor_id = NULL WHERE job_id = ?",
                (job_id,),
            )
        assert store.deliveries_for_job(job_id) == []
    for _ in range(2):  # a second restart finds nothing in submitting and queues nothing
        async with running(
            settings, providers={"fake": FakeProvider(speed=1, clock=clock)}, clock=clock
        ) as (client, app):
            store = app.state.store
            job = store.get_job(job_id)
            assert job.state is JobState.FAILED and job.last_error == SUBMIT_UNKNOWN
            [delivery] = store.deliveries_for_job(job_id)
            assert delivery.event_type == "job.failed"
            assert json.loads(delivery.payload)["summary"]["error"] == SUBMIT_UNKNOWN


def test_the_sweep_and_its_events_commit_together(tmp_path):
    store = Store(str(tmp_path / "db.sqlite"))
    store.insert_job(
        Job(
            id="job_a",
            provider="fake",
            model="fake-ok",
            tier="soonest",
            state=JobState.SUBMITTING,
            created_at=0.0,
            updated_at=0.0,
            deadline=None,
            worst_case_finish=0.0,
            turns_expected=1,
            max_output_tokens=100,
            instructions=None,
            webhook_url=HOOK,
            metadata={},
            decision_reason="test",
            estimate={},
            continuation_id=None,
            last_error=None,
        )
    )
    store.insert_turn("job_a", 1, 2.0, 0.0, state=JobState.SUBMITTING)
    seen: list[str] = []

    def stop(job) -> None:
        seen.append(job.id)
        raise RuntimeError("stopped before the event write")

    with pytest.raises(RuntimeError):
        store.fail_stale_submitting(10.0, "lost", "lost follow-up", on_job_failed=stop)
    assert seen == ["job_a"]
    # Rolled back: the job is still in submitting, so the next start fails it with its event.
    assert store.get_job("job_a").state is JobState.SUBMITTING
    assert store.latest_turn("job_a").state is JobState.SUBMITTING
    assert (
        store.fail_stale_submitting(10.0, "lost", "lost follow-up", on_job_failed=seen.append) == 1
    )
    assert store.get_job("job_a").state is JobState.FAILED
    store.close()
