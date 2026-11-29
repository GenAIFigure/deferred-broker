"""Job detail of a best-effort tier never claims a planned duration.

Jobs stored by 1.2 on a tier without a vendor completion target recorded an automatic
decision that "plans 0h". Job detail shows the best-effort wording in ``decision``
next to the null ``worst_case_finish`` and keeps the stored text, unchanged, in
``recorded_decision``.
"""

from __future__ import annotations

import sqlite3

from conftest import AUTH, START, running

from deferred_broker.store import MIGRATIONS

OLD_SOONEST = (
    "fake/soonest plans 0h for 1 turn(s) within 2.0h and is the cheapest of 3 fitting "
    "option(s) (estimated tier cost)"
)
OLD_2H = (
    "fake/2h plans 2h for 1 turn(s) within 3.0h and is the cheapest of 2 fitting "
    "option(s) (estimated tier cost)"
)
OLD_SOONEST_SKIPPED = (
    "fake/soonest plans 0h for 2 turn(s) within 1.5h and is the cheapest of 1 fitting "
    "option(s) (price unknown, by discount); not allowed by the operator price file: x:y"
)


def _v12_database(path: str) -> None:
    """Schema version 4 (1.2.0) with jobs whose decisions 1.2 wrote."""
    conn = sqlite3.connect(path, isolation_level=None)
    conn.execute("CREATE TABLE schema_version (version INTEGER)")
    for version, script in enumerate(MIGRATIONS[:4], start=1):
        for statement in script.split(";"):
            if statement.strip():
                conn.execute(statement)
        conn.execute("INSERT INTO schema_version VALUES (?)", (version,))
    jobs = (
        ("job_soonest", "soonest", OLD_SOONEST),
        ("job_2h", "2h", OLD_2H),
        ("job_skipped", "soonest", OLD_SOONEST_SKIPPED),
        ("job_explicit", "soonest", "tier fake/soonest set explicitly"),
    )
    for job_id, tier, reason in jobs:
        conn.execute(
            """INSERT INTO jobs (id, provider, model, tier, state, created_at, updated_at,
               deadline, worst_case_finish, turns_expected, metadata, decision_reason,
               estimate)
               VALUES (?, 'fake', 'fake-ok', ?, 'completed', ?, ?, ?, ?, 1, '{}', ?, '{}')""",
            (job_id, tier, START, START, START + 7200, START, reason),
        )
    conn.close()


async def _views(make_settings, clock, path: str) -> dict[str, dict]:
    settings = make_settings(BROKER_DB_PATH=path)
    async with running(settings, clock=clock) as (client, _app):
        ids = ("job_soonest", "job_2h", "job_skipped", "job_explicit")
        return {i: (await client.get(f"/jobs/{i}", headers=AUTH)).json() for i in ids}


async def test_an_upgraded_best_effort_job_shows_the_best_effort_decision(
    make_settings, clock, tmp_path
):
    path = str(tmp_path / "v12.sqlite")
    _v12_database(path)
    view = (await _views(make_settings, clock, path))["job_soonest"]
    assert view["worst_case_finish"] is None
    assert view["decision"] == (
        "best effort: fake/soonest has no vendor completion target, so the job has no "
        "finish bound; it is the cheapest of 3 option(s) within 2.0h for 1 turn(s) "
        "(estimated tier cost)"
    )
    assert "plans 0h" not in view["decision"]
    assert view["recorded_decision"] == OLD_SOONEST


async def test_the_stored_decision_is_not_rewritten(make_settings, clock, tmp_path):
    path = str(tmp_path / "v12.sqlite")
    _v12_database(path)
    await _views(make_settings, clock, path)
    conn = sqlite3.connect(path)
    try:
        (stored,) = conn.execute(
            "SELECT decision_reason FROM jobs WHERE id = 'job_soonest'"
        ).fetchone()
    finally:
        conn.close()
    assert stored == OLD_SOONEST


async def test_other_upgraded_decisions(make_settings, clock, tmp_path):
    path = str(tmp_path / "v12.sqlite")
    _v12_database(path)
    views = await _views(make_settings, clock, path)
    # A tier with a target keeps its decision and its bound.
    two = views["job_2h"]
    assert (two["decision"], two["recorded_decision"]) == (OLD_2H, None)
    assert two["worst_case_finish"] is not None
    # The rest of the stored sentence is kept.
    skipped = views["job_skipped"]
    assert skipped["decision"] == (
        "best effort: fake/soonest has no vendor completion target, so the job has no "
        "finish bound; it is the cheapest of 1 option(s) within 1.5h for 2 turn(s) "
        "(price unknown, by discount); not allowed by the operator price file: x:y"
    )
    assert skipped["recorded_decision"] == OLD_SOONEST_SKIPPED
    # An explicit choice claimed no duration; the view adds the best-effort note.
    explicit = views["job_explicit"]
    assert explicit["decision"] == (
        "tier fake/soonest set explicitly; best effort: fake/soonest has no vendor "
        "completion target, so the job has no finish bound"
    )
    assert explicit["recorded_decision"] == "tier fake/soonest set explicitly"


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
    assert view["recorded_decision"] is None
