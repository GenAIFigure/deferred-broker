"""GET /jobs, deadline_missed in the job view, and the OpenAPI schema route."""

from conftest import AUTH, running

from deferred_broker.api import iso
from deferred_broker.providers.fake import FakeProvider


def fake(clock):
    return {"fake": FakeProvider(speed=1, clock=clock)}


async def submit(client, **extra) -> dict:
    body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "2h", **extra}
    response = await client.post("/jobs", json=body, headers=AUTH)
    assert response.status_code == 202, response.text
    return response.json()


async def test_list_newest_first_with_summary_fields(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        first = await submit(client, metadata={"n": "1"})
        clock.advance(10)
        second = await submit(client, model="fake-fail")
        response = await client.get("/jobs", headers=AUTH)
        assert response.status_code == 200
        page = response.json()
        assert [j["id"] for j in page["jobs"]] == [second["id"], first["id"]]
        assert page["next_cursor"] is None
        item = page["jobs"][1]
        assert set(item) == {
            "id",
            "provider",
            "model",
            "tier",
            "state",
            "overdue",
            "deadline",
            "deadline_missed",
            "created_at",
            "updated_at",
            "metadata",
            "last_error",
            "turns",
        }
        assert item["turns"] == 1 and item["metadata"] == {"n": "1"}
        assert item["state"] == "queued" and item["overdue"] is False
        assert item["created_at"] == first["created_at"]


async def test_filters(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        ok = await submit(client)
        clock.advance(10)
        middle = clock()
        cancelled = await submit(client)
        await client.post(f"/jobs/{cancelled['id']}/cancel", headers=AUTH)
        clock.advance(10)
        later = await submit(client)

        async def ids(params) -> list[str]:
            response = await client.get("/jobs", params=params, headers=AUTH)
            assert response.status_code == 200, response.text
            return [j["id"] for j in response.json()["jobs"]]

        assert await ids({"state": "cancelled"}) == [cancelled["id"]]
        assert await ids({"state": "queued,cancelled"}) == [
            later["id"],
            cancelled["id"],
            ok["id"],
        ]
        assert await ids([("state", "queued"), ("state", "cancelled")]) == await ids(
            {"state": "queued,cancelled"}
        )
        assert await ids({"provider": "fake"}) == [later["id"], cancelled["id"], ok["id"]]
        assert await ids({"provider": "openai"}) == []
        # created_after is inclusive, created_before exclusive.
        assert await ids({"created_after": iso(middle)}) == [later["id"], cancelled["id"]]
        assert await ids({"created_before": iso(middle)}) == [ok["id"]]
        assert await ids({"created_after": iso(middle), "created_before": iso(middle + 10)}) == [
            cancelled["id"]
        ]


async def test_keyset_pages_cover_every_job_once(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        made = []
        for i in range(7):
            made.append((await submit(client))["id"])
            if i % 2:  # pairs share created_at, so the id breaks the tie
                clock.advance(1)
        seen: list[str] = []
        cursor = None
        pages = 0
        while True:
            params = {"limit": 3, **({"cursor": cursor} if cursor else {})}
            page = (await client.get("/jobs", params=params, headers=AUTH)).json()
            seen += [j["id"] for j in page["jobs"]]
            pages += 1
            cursor = page["next_cursor"]
            if cursor is None:
                break
        assert pages == 3
        assert sorted(seen) == sorted(made) and len(seen) == len(set(seen))
        full = (await client.get("/jobs", params={"limit": 200}, headers=AUTH)).json()
        assert [j["id"] for j in full["jobs"]] == seen


async def test_list_validation(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        await submit(client)
        cases = [
            ({"state": "done"}, "unknown state 'done'; allowed: submitting, queued"),
            ({"state": "queued,nope"}, "unknown state 'nope'"),
            ({"cursor": "not-a-cursor"}, "invalid cursor"),
            ({"cursor": "WzEsMl0"}, "invalid cursor"),  # [1,2]: id is not a string
            ({"limit": 0}, "limit"),
            ({"limit": 201}, "limit"),
            ({"provider": "azure"}, "provider"),
            ({"created_after": "2027-01-01T00:00:00"}, "created_after"),  # no timezone
            ({"created_before": "yesterday"}, "created_before"),
        ]
        for params, message in cases:
            response = await client.get("/jobs", params=params, headers=AUTH)
            assert response.status_code == 422, params
            assert message in response.text, (params, response.text)


async def test_list_needs_the_token(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        assert (await client.get("/jobs")).status_code == 401
        wrong = await client.get("/jobs", headers={"Authorization": "Bearer nope"})
        assert wrong.status_code == 401


async def test_deadline_missed_in_list_and_view(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        tight = await submit(client, tier=None, deadline_hours=3)
        loose = await submit(client, tier=None, deadline_hours=48)
        no_deadline = await submit(client)
        assert tight["deadline_missed"] is False
        clock.advance(4 * 3600)  # past the tight deadline, nothing polled
        view = (await client.get(f"/jobs/{tight['id']}", headers=AUTH)).json()
        assert view["deadline_missed"] is True
        listed = {j["id"]: j for j in (await client.get("/jobs", headers=AUTH)).json()["jobs"]}
        assert listed[tight["id"]]["deadline_missed"] is True
        assert listed[loose["id"]]["deadline_missed"] is False
        assert listed[no_deadline["id"]]["deadline_missed"] is False


async def test_job_view_skips_deliveries_without_webhook(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, app):
        job = await submit(client)
        store = app.state.store
        calls = []
        original = store.deliveries_for_job
        store.deliveries_for_job = lambda job_id: calls.append(job_id) or original(job_id)
        view = (await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()
        assert view["webhook"] is None
        assert calls == []


async def test_openapi_schema_is_behind_the_token(make_settings, clock):
    async with running(make_settings(), providers=fake(clock), clock=clock) as (client, _):
        assert (await client.get("/openapi.json")).status_code == 401
        response = await client.get("/openapi.json", headers=AUTH)
        assert response.status_code == 200
        paths = response.json()["paths"]
        assert {"/jobs", "/jobs/{job_id}", "/savings"} <= set(paths)
        assert "get" in paths["/jobs"] and "post" in paths["/jobs"]
        for docs in ("/docs", "/redoc"):
            assert (await client.get(docs, headers=AUTH)).status_code == 404
