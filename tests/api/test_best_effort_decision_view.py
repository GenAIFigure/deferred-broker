"""Job detail of a best-effort tier never claims a planned duration: the decision says
best effort, next to a null ``worst_case_finish``."""

from __future__ import annotations

from conftest import AUTH, running


async def test_a_new_best_effort_job_shows_its_decision_unchanged(make_settings, clock):
    async with running(make_settings(), clock=clock) as (client, _app):
        body = {
            "provider": "fake",
            "model": "fake-ok",
            "input": "hi",
            "tier": "soonest",
            "deadline": "2027-01-15T10:00:00Z",
        }
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 202, response.text
        view = (await client.get(f"/jobs/{response.json()['id']}", headers=AUTH)).json()
    assert view["decision"].startswith("tier fake/soonest set explicitly; best effort: ")
    assert view["worst_case_finish"] is None
    assert "recorded_decision" not in view
