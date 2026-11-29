"""A job whose stored tools are marked as rewritten is never continued with them, and a
new job is stored as checked."""

from __future__ import annotations

import json

from conftest import AUTH, Clock, running

from deferred_broker.providers.fake import FakeProvider
from deferred_broker.states import JobState
from deferred_broker.store import Job, Store

NOW = 1_800_000_000.0
NEEDLE = "SENTINEL-v12-credential-0123456789abcdef"
CREDENTIAL_TOOLS = [
    {"type": "function", "name": "lookup", "parameters": {"type": "object"}},
    {
        "type": "mcp",
        "server_label": "wiki",
        "server_url": f"https://mcp.example.com/sse?api_key={NEEDLE}",
        "authorization": NEEDLE,
        "headers": {"X-Api-Key": NEEDLE},
    },
    {"type": "mcp_server", "name": "w", "url": "https://m.example", "token": f"Bearer {NEEDLE}"},
]
CLEAN_TOOLS = [
    {"type": "function", "name": "login", "parameters": {"properties": {"token": {}}}},
    # An empty credential field holds nothing: the row is left as it is.
    {"type": "mcp", "server_label": "x", "server_url": "https://mcp.example.com", "headers": {}},
]
VENDOR_ID = "fake:fake-ok:soonest:first:1800000000000:aa"


def stored_job(store: Store, job_id: str, tools: list, *, redacted: bool) -> None:
    """A completed job with one finished vendor turn, written through the Store."""
    store.insert_job(
        Job(
            job_id,
            "fake",
            "fake-ok",
            "soonest",
            JobState.COMPLETED,
            NOW,
            NOW,
            None,
            NOW,
            2,
            256,
            None,
            None,
            {},
            "r",
            {},
            None,
            None,
            tools=tools,
            tools_redacted=redacted,
        )
    )
    turn = store.insert_turn(job_id, 1, 0.0, NOW, max_output_tokens=256)
    store.update_turn(turn.id, vendor_id=VENDOR_ID, state=JobState.IN_PROGRESS)
    store.update_turn(turn.id, state=JobState.COMPLETED, finished_at=NOW + 1, updated_at=NOW + 1)


def row(store: Store, job_id: str) -> tuple[list | None, int | None]:
    r = store._conn.execute(
        "SELECT tools, tools_redacted FROM jobs WHERE id = ?", (job_id,)
    ).fetchone()
    return (json.loads(r["tools"]) if r["tools"] else None), r["tools_redacted"]


async def test_a_redacted_job_is_not_continued_and_a_clean_one_is(make_settings, tmp_path):
    path = tmp_path / "broker.db"
    # No path of this release marks a row; the input is written directly, on the
    # baseline schema, to check that such a row fails closed.
    store = Store(str(path))
    stored_job(store, "job_cred", CREDENTIAL_TOOLS, redacted=True)
    stored_job(store, "job_clean", CLEAN_TOOLS, redacted=False)
    store.close()
    clock = Clock(NOW + 60)
    sent: list[object] = []

    class Recording(FakeProvider):
        async def continue_(self, previous_vendor_id, request):
            sent.append(request.tools)
            return await super().continue_(previous_vendor_id, request)

    settings = make_settings(BROKER_DB_PATH=str(path))
    providers = {"fake": Recording(speed=1, clock=clock)}
    async with running(settings, providers=providers, clock=clock) as (client, app):
        body = {"after_turn": 1, "input": "next"}
        refused = await client.post("/jobs/job_cred/continue", json=body, headers=AUTH)
        assert refused.status_code == 409, refused.text
        assert "submit a new job" in refused.json()["detail"]
        assert sent == []  # nothing reached the vendor
        assert app.state.store.latest_turn("job_cred").seq == 1  # no turn reserved

        view = (await client.get("/jobs/job_cred", headers=AUTH)).json()
        assert NEEDLE not in json.dumps(view)

        accepted = await client.post("/jobs/job_clean/continue", json=body, headers=AUTH)
        assert accepted.status_code == 202, accepted.text
        assert sent == [tuple(CLEAN_TOOLS)]
        assert app.state.store.latest_turn("job_clean").state is not JobState.FAILED


async def test_a_new_job_is_stored_as_checked(make_settings, clock):
    tools = [{"type": "function", "name": "f"}]
    body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
    async with running(
        make_settings(), providers={"fake": FakeProvider(speed=1, clock=clock)}, clock=clock
    ) as (client, app):
        with_tools = await client.post("/jobs", json={**body, "tools": tools}, headers=AUTH)
        without = await client.post("/jobs", json=body, headers=AUTH)
        store: Store = app.state.store
        assert row(store, with_tools.json()["id"]) == (tools, 0)
        assert row(store, without.json()["id"]) == (None, 0)
