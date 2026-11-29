"""A continuation does the same work however many refused attempts came before it.

Each refused follow-up stays on record as a turn without a vendor id. A continuation
looks for the newest turn the vendor accepted and for an attempt with an unknown create
outcome after it. Both are indexed lookups, so the rows read into the broker and the
work SQLite does stay the same as the refusal history grows. Before, every continuation
read and parsed every attempt since the newest accepted turn, so a series of retries
cost quadratic work on the event loop.
"""

from __future__ import annotations

import pytest
from conftest import AUTH, running

from deferred_broker import store as store_module
from deferred_broker.providers.base import ProviderError
from deferred_broker.providers.fake import RUN_FOR, FakeProvider
from deferred_broker.states import JobState

STEP_GRAIN = 10  # SQLite virtual machine instructions per progress callback


class Vendor(FakeProvider):
    """Every follow-up create is refused with HTTP 400."""

    def __init__(self, clock) -> None:
        super().__init__(speed=1, clock=clock)

    async def continue_(self, previous_vendor_id, request):
        raise ProviderError("HTTP 400: invalid input", status_code=400)


async def measured_refusal(
    make_settings, clock, monkeypatch, tmp_path, history: int
) -> tuple[int, int]:
    """Rows read into turns and SQLite steps for one refused continuation after
    ``history`` refused ones, on a database of its own."""
    vendor = Vendor(clock)
    settings = make_settings(BROKER_DB_PATH=str(tmp_path / f"history-{history}.db"))
    async with running(settings, providers={"fake": vendor}, clock=clock) as (client, app):
        body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
        job_id = (await client.post("/jobs", json=body, headers=AUTH)).json()["id"]
        for _ in range(int(6 * RUN_FOR / 30)):
            clock.advance(30)
            await app.state.poller.run_once()
        store = app.state.store
        assert store.get_job(job_id).state is JobState.COMPLETED
        url = f"/jobs/{job_id}/continue"
        for seq in range(1, history + 1):
            refused = await client.post(url, json={"after_turn": seq, "input": "x"}, headers=AUTH)
            assert refused.status_code == 422, refused.text

        rows = 0
        real_turn = store_module._turn

        def counted(row):
            nonlocal rows
            rows += 1
            return real_turn(row)

        steps = 0

        def step() -> int:
            nonlocal steps
            steps += 1
            return 0

        monkeypatch.setattr(store_module, "_turn", counted)
        store._conn.set_progress_handler(step, STEP_GRAIN)
        try:
            last = {"after_turn": history + 1, "input": "x"}
            answer = await client.post(url, json=last, headers=AUTH)
        finally:
            store._conn.set_progress_handler(None, 0)
            monkeypatch.setattr(store_module, "_turn", real_turn)
        assert answer.status_code == 422, answer.text
    return rows, steps


@pytest.mark.parametrize("history", [200])
async def test_a_continuation_after_many_refusals_does_bounded_work(
    make_settings, clock, monkeypatch, tmp_path, history
):
    few_rows, few_steps = await measured_refusal(make_settings, clock, monkeypatch, tmp_path, 2)
    many_rows, many_steps = await measured_refusal(
        make_settings, clock, monkeypatch, tmp_path, history
    )
    assert many_rows == few_rows, (few_rows, many_rows)
    # The same statements on a larger table: an index lookup takes about the same steps
    # (here about 90 callbacks either way). One scan over the 200 attempts, as a lookup
    # of the newest accepted turn without its index made, doubles them.
    assert many_steps <= few_steps + 10, (few_steps, many_steps)
