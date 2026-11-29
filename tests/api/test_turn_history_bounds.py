"""GET /jobs/{id}/turns takes after_seq in SQLite's signed 64-bit range only."""

from __future__ import annotations

from conftest import AUTH, running

from deferred_broker.providers.fake import FakeProvider

SEQ_MAX = 2**63 - 1


async def test_after_seq_above_the_signed_64_bit_range_is_422(make_settings, clock):
    """after_seq=9223372036854775808 reached SQLite and raised an uncaught OverflowError
    while binding it. A value above 2**63 - 1 is now 422, and the largest value is an
    empty last page."""
    providers = {"fake": FakeProvider(speed=1, clock=clock)}
    async with running(make_settings(), providers=providers, clock=clock) as (client, _):
        body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
        job_id = (await client.post("/jobs", json=body, headers=AUTH)).json()["id"]
        url = f"/jobs/{job_id}/turns"
        for value in (SEQ_MAX + 1, 10**30):
            response = await client.get(url, params={"after_seq": value}, headers=AUTH)
            assert response.status_code == 422, response.text
            assert "after_seq" in response.text
        last = await client.get(url, params={"after_seq": SEQ_MAX}, headers=AUTH)
        assert last.status_code == 200
        assert last.json() == {"turns": [], "next_after_seq": None}
        first = await client.get(url, params={"after_seq": 0}, headers=AUTH)
        assert [t["seq"] for t in first.json()["turns"]] == [1]
