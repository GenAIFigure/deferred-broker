"""A credential the broker recognises in a tool URL path is never stored and never sent:
the submit is refused with 422 before anything is written, the message names the field
and not the value, and the vendor sees no request. What job detail shows for an
accepted job is what is stored and what is sent, so job detail never has to mask a
path credential that SQLite keeps. A commit or content hash as a whole path segment
is a documented precision limit and is accepted unchanged."""

from __future__ import annotations

import json
from pathlib import Path
from urllib.parse import quote

import pytest
from conftest import AUTH, Clock, running

from deferred_broker.providers.fake import FakeProvider

# Made-up values of credential shapes; none is a live key.
OPAQUE = "Q7vXk2mP9rT4wZ8nB3cF6hJ1sL5dG0aY"  # base62, 32 characters
B64_40 = "OL3s+s5KvRIQjzkevAcOg+gYCmvU9Doq//zTwZBX"  # standard base64 with + and /
OPENAI_KEY = "sk-live-" + "Qx7Rt2Lm9Vb4Nc8Kd1Fh6Gj3Ws5Ye0ZaPo"
UPPER_HEX_40 = "9FCEB02D0AE598E95DC970B74767F19372D61AF8"
GIT_SHA = "9fceb02d0ae598e95dc970b74767f19372d61af8"

PATH_CREDENTIALS = {
    "opaque": OPAQUE,
    "base64-encoded-slashes": quote(B64_40, safe=""),
    "known-format": OPENAI_KEY,
    "uppercase-hex": UPPER_HEX_40,
}


def openai_mcp(url: str) -> dict[str, object]:
    return {"type": "mcp", "server_label": "wiki", "server_url": url}


def google_mcp(url: str) -> dict[str, object]:
    return {"type": "mcp_server", "name": "wiki", "url": url}


def nested(url: str) -> dict[str, object]:
    # An absolute URL as a list element under a field of no particular name.
    return {"type": "mcp", "server_label": "wiki", "mirrors": ["https://a.example.com/x", url]}


class Recording(FakeProvider):
    def __init__(self, clock: Clock) -> None:
        super().__init__(speed=1, clock=clock)
        self.sent: list[object] = []

    async def submit(self, request):
        self.sent.append(request.tools)
        return await super().submit(request)


def in_database_files(db_path: str, needle: str) -> bool:
    path = Path(db_path)
    files = (path, path.with_name(path.name + "-wal"))
    return any(p.exists() and needle.encode() in p.read_bytes() for p in files)


@pytest.mark.parametrize("shape", [openai_mcp, google_mcp, nested], ids=lambda f: f.__name__)
@pytest.mark.parametrize("secret", list(PATH_CREDENTIALS.values()), ids=list(PATH_CREDENTIALS))
async def test_a_recognised_path_credential_is_refused_before_it_is_stored(
    make_settings, shape, secret
):
    clock = Clock()
    settings = make_settings()
    provider = Recording(clock)
    tool = shape(f"https://mcp.example.com/u/{secret}/sse")
    body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
    async with running(settings, providers={"fake": provider}, clock=clock) as (client, app):
        response = await client.post("/jobs", json={**body, "tools": [tool]}, headers=AUTH)
        assert response.status_code == 422, response.text
        assert "must not carry credentials" in response.text
        assert secret not in response.text and OPAQUE not in response.text
        listed = (await client.get("/jobs", headers=AUTH)).json()
        assert listed["jobs"] == []
        count = app.state.store._conn.execute("SELECT COUNT(*) FROM jobs").fetchone()[0]
        assert count == 0
    assert provider.sent == []
    assert not in_database_files(settings.db_path, secret)


async def test_what_job_detail_shows_is_what_is_stored_and_sent(make_settings):
    clock = Clock()
    settings = make_settings()
    provider = Recording(clock)
    # A commit hash as a whole path segment is accepted (a documented limit): it is
    # stored, shown and sent unchanged, and job detail masks nothing.
    tool = openai_mcp(f"https://raw.githubusercontent.com/org/repo/{GIT_SHA}/mcp")
    body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
    async with running(settings, providers={"fake": provider}, clock=clock) as (client, app):
        response = await client.post("/jobs", json={**body, "tools": [tool]}, headers=AUTH)
        assert response.status_code == 202, response.text
        job_id = response.json()["id"]
        view = (await client.get(f"/jobs/{job_id}", headers=AUTH)).json()
        stored = app.state.store._conn.execute(
            "SELECT tools FROM jobs WHERE id = ?", (job_id,)
        ).fetchone()[0]
    assert view["tools"] == [tool]
    assert "REDACTED" not in json.dumps(view)
    assert json.loads(stored) == [tool]
    assert provider.sent == [(tool,)]
