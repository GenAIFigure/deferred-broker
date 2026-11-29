"""A job with a webhook_url but no recorded registration is never sent: submit records
the registration with every webhook_url, and none is derived later from the URL, also
when a configured registration covers it."""

from __future__ import annotations

import base64
import json

import httpx
from conftest import Clock

from deferred_broker.states import JobState
from deferred_broker.store import Job, Store
from deferred_broker.webhooks import WebhookQueue

PREFIX = "https://hooks.example.com"
URL = "https://hooks.example.com/in"
KEY = "whsec_" + base64.b64encode(b"k" * 32).decode()


async def test_a_job_without_a_recorded_registration_is_not_sent(make_settings):
    clock = Clock()
    settings = make_settings(BROKER_WEBHOOK_ENDPOINTS=json.dumps({PREFIX: KEY}))
    store = Store(settings.db_path)
    # No path of this release stores such a row; it is written directly, on the baseline
    # schema, to check that the missing registration fails closed.
    store.insert_job(
        Job(
            "job_unbound",
            "fake",
            "fake-ok",
            "soonest",
            JobState.COMPLETED,
            clock(),
            clock(),
            None,
            clock(),
            1,
            16,
            None,
            URL,
            {},
            "r",
            {},
            None,
            None,
        )
    )
    requests: list[httpx.Request] = []

    def capture(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200)

    queue = WebhookQueue(
        store,
        settings,
        httpx.AsyncClient(transport=httpx.MockTransport(capture)),
        clock=clock,
        rand=lambda: 1.0,
    )
    job = store.get_job("job_unbound")
    assert job is not None
    queue.enqueue(job, JobState.COMPLETED, None)
    clock.advance(1)
    await queue.run_once()
    assert requests == []
    (delivery,) = store.deliveries_for_job("job_unbound")
    assert delivery.state == "failed"
    assert "no recorded webhook endpoint registration" in (delivery.last_error or "")
    # Nothing was bound from the URL.
    assert store.get_job("job_unbound").webhook_endpoint is None
    store.close()
