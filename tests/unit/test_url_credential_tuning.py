"""The opaque URL credential rule: percent-encoded standard base64 secrets are one run
and refused, commit and content hashes and CamelCase names with digits are accepted,
``data:`` URLs are content, and the startup scrub of stored rows applies only the
precise rules, so a false positive of the opaque rule never rewrites a stored job."""

from __future__ import annotations

import base64
import json
import random
import sqlite3
from pathlib import Path
from urllib.parse import quote

import pytest
from conftest import AUTH, Clock, running

from deferred_broker.providers.fake import FakeProvider
from deferred_broker.store import MIGRATIONS, Store
from deferred_broker.tool_policy import (
    REDACTED,
    check_tools,
    credential_paths,
    redact_tool_credentials,
)

# Made-up values of real credential shapes; none is a live key.
AWS_SECRET = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"  # the AWS documentation example
B64_32 = "WTAmOTizcKG1dp+g8Ug/lakNnfLxMNYP"
B64_32_PADDED = "z3AcIeZhBb2Dr2M/UJ/cZZxHFWR3tOo="
B64_40 = "OL3s+s5KvRIQjzkevAcOg+gYCmvU9Doq//zTwZBX"
B64_64 = "B6/GBTVYzvCSqTF2KbL/WuY3BSs4OWWceP35HQqqYn4AoxcP+3bcN8HqqsSZI5VJ"
BASE64_SECRETS = [AWS_SECRET, B64_32, B64_32_PADDED, B64_40, B64_64]
OPAQUE = "Q7vXk2mP9rT4wZ8nB3cF6hJ1sL5dG0aY"  # base62, 32 characters
OPENAI_KEY = "sk-live-" + "Qx7Rt2Lm9Vb4Nc8Kd1Fh6Gj3Ws5Ye0ZaPo"
GIT_SHA = "9fceb02d0ae598e95dc970b74767f19372d61af8"
SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"


def mcp(url: str) -> dict[str, str]:
    return {"type": "mcp", "server_label": "wiki", "server_url": url}


def encoded(secret: str) -> str:
    return quote(secret, safe="")


@pytest.mark.parametrize("secret", BASE64_SECRETS)
@pytest.mark.parametrize(
    "template",
    [
        "https://mcp.example.com/k/{encoded}/sse",
        "https://mcp.example.com/sse?s={encoded}",
        "https://mcp.example.com/sse?s={raw}",
        "https://mcp.example.com/sse?v=2&state={encoded}#top",
        "https://mcp.example.com/sse#s={encoded}",
    ],
)
def test_a_standard_base64_secret_is_refused_as_one_run(secret, template):
    url = template.format(encoded=encoded(secret), raw=secret)
    assert credential_paths([mcp(url)]) == ["tools[0].server_url"]
    message = check_tools([mcp(url)])
    assert message is not None and secret not in message and encoded(secret) not in message
    redacted = redact_tool_credentials([mcp(url)])
    assert redacted is not None
    shown = json.dumps(redacted)
    assert secret not in shown and encoded(secret) not in shown
    assert credential_paths(redacted) == []


@pytest.mark.parametrize(
    "url",
    [
        # Commit and content hashes as a whole path segment.
        f"https://raw.githubusercontent.com/org/repo/{GIT_SHA}/openapi.json",
        f"https://example.com/blobs/sha256:{SHA256}",
        f"https://example.com/blobs/{SHA256}/mcp",
        f"https://example.com/commits/sha1:{GIT_SHA}/sse",
        # CamelCase names with digits.
        "https://mcp.example.com/tools/GetCustomerOrderHistoryByRegionV2Endpoint/sse",
        "https://bucket.s3.amazonaws.com/releases/v1.2.3/MyToolServerConfigurationFile2026Release.json",
        "https://mcp.example.com/ProductionServerForEuropeWest2Region/mcp",
        "https://mcp.example.com/servers/MCPGatewayForCustomerSupportTeamV3/sse",
        "https://mcp.example.com/tenants/acme-NorthwindInventoryServiceV2-eu-west-1/mcp",
    ],
)
def test_hashes_and_camel_case_names_are_accepted(url):
    assert credential_paths([mcp(url)]) == []
    assert check_tools([mcp(url)]) is None
    assert redact_tool_credentials([mcp(url)]) == [mcp(url)]


@pytest.mark.parametrize(
    "url",
    [
        # A hex digest is accepted only as a whole lowercase path segment.
        f"https://mcp.example.com/sse?s={GIT_SHA}",
        f"https://mcp.example.com/u/{GIT_SHA.upper()}/sse",
        f"https://mcp.example.com/u/{GIT_SHA}x/sse",
        # Shapes the rule cannot tell from a key, refused at submit.
        "https://mcp.example.com/servers/3f2b8c1e9a4d4e2b8f1a7c6d5e4b3a21/mcp",
        "https://ipfs.io/ipfs/bafybeigdyrzt5sfp7udm7hu76uh7y26nf3efuylqabf3oclgtqy55fbzdi/mcp",
        "https://mcp.example.com/sse?session=dGhpcyBpcyBub3QgYSBzZWNyZXQgYXQgYWxs",
        f"https://mcp.example.com/u/{OPAQUE[:16]}%2F{OPAQUE[16:]}/sse",
    ],
)
def test_shapes_documented_as_refused_stay_refused(url):
    assert credential_paths([mcp(url)]) == ["tools[0].server_url"]


def test_a_data_url_is_content_not_an_address():
    png = base64.b64encode(random.Random(3).randbytes(3000)).decode()
    tool = {
        "type": "image_generation",
        "input_image_mask": {"image_url": f"data:image/png;base64,{png}"},
    }
    assert check_tools([tool]) is None
    assert redact_tool_credentials([tool]) == [tool]
    # A known credential format is still refused, wherever it stands.
    leaky = {"type": "image_generation", "input_image_mask": {"image_url": f"data:,{OPENAI_KEY}"}}
    assert credential_paths([leaky]) == ["tools[0].input_image_mask.image_url"]


async def test_submit_accepts_an_inline_image_mask(make_settings, clock):
    png = base64.b64encode(random.Random(5).randbytes(600)).decode()
    tool = {
        "type": "image_generation",
        "input_image_mask": {"image_url": f"data:image/png;base64,{png}"},
    }
    body = {
        "provider": "fake",
        "model": "fake-ok",
        "input": "hi",
        "tier": "soonest",
        "tools": [tool],
    }
    providers = {"fake": FakeProvider(speed=1, clock=clock)}
    async with running(make_settings(), providers=providers, clock=clock) as (client, _):
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 202, response.text
        view = (await client.get(f"/jobs/{response.json()['id']}", headers=AUTH)).json()
        assert view["tools"] == [tool]


def test_a_known_format_in_prose_is_refused():
    tool = {
        "type": "function",
        "name": "lookup_key",
        "description": "Look up an AWS access key id such as AKIAIOSFODNN7EXAMPLE",
        "parameters": {"type": "object"},
    }
    assert credential_paths([tool]) == ["tools[0].description"]


@pytest.mark.parametrize(
    ("tool", "precise"),
    [
        (mcp(f"https://mcp.example.com/u/{OPAQUE}/sse"), []),
        (mcp(f"https://mcp.example.com/sse?s={encoded(B64_40)}"), []),
        (mcp(f"https://mcp.example.com/{OPENAI_KEY}/sse"), ["tools[0].server_url"]),
        (mcp("https://user:pass@mcp.example.com/sse"), ["tools[0].server_url"]),
        (mcp(f"https://mcp.example.com/sse?api_key={OPAQUE}"), ["tools[0].server_url"]),
        ({"type": "mcp", "server_label": "x", "authorization": "abc"}, ["tools[0].authorization"]),
        ({"type": "mcp", "server_label": f"Bearer {OPAQUE}"}, ["tools[0].server_label"]),
    ],
)
def test_the_precise_rules_leave_out_only_the_opaque_rule(tool, precise):
    assert credential_paths([tool], opaque=False) == precise
    assert credential_paths([tool]) != []  # the submit check refuses all of them
    if not precise:
        assert redact_tool_credentials([tool], opaque=False) == [tool]


VENDOR_ID = "fake:fake-ok:soonest:first:1800000000000:aa"
NOW = 1_800_000_000.0


def schema_four(path: Path, jobs: dict[str, list]) -> None:
    """A database with the 1.2.0 schema (version 4) and one finished job per entry."""
    conn = sqlite3.connect(path, isolation_level=None)
    conn.execute("CREATE TABLE schema_version (version INTEGER)")
    for version, script in enumerate(MIGRATIONS[:4], start=1):
        conn.execute("BEGIN")
        for statement in script.split(";"):
            if statement.strip():
                conn.execute(statement)
        conn.execute("INSERT INTO schema_version VALUES (?)", (version,))
        conn.execute("COMMIT")
    for job_id, tools in jobs.items():
        conn.execute(
            "INSERT INTO jobs (id, provider, model, tier, state, created_at, updated_at,"
            " deadline, worst_case_finish, turns_expected, max_output_tokens, instructions,"
            " webhook_url, metadata, decision_reason, estimate, continuation_id, last_error,"
            " idempotency_key, tools, vendor_options) VALUES (?, 'fake', 'fake-ok',"
            " 'soonest', 'completed', ?, ?, NULL, ?, 2, 256, NULL, NULL, '{}', 'r', '{}',"
            " NULL, NULL, NULL, ?, NULL)",
            (job_id, NOW, NOW, NOW, json.dumps(tools)),
        )
        conn.execute(
            "INSERT INTO turns (job_id, seq, vendor_id, state, target_hours, submitted_at,"
            " finished_at, updated_at, max_output_tokens) VALUES (?, 1, ?, 'completed',"
            " 0.0, ?, ?, ?, 256)",
            (job_id, VENDOR_ID, NOW, NOW + 1, NOW + 1),
        )
    conn.close()


def stored(store: Store, job_id: str) -> tuple[list, int]:
    row = store._conn.execute(
        "SELECT tools, tools_redacted FROM jobs WHERE id = ?", (job_id,)
    ).fetchone()
    return json.loads(row["tools"]), row["tools_redacted"]


async def test_the_upgrade_scrub_never_rewrites_on_the_opaque_rule_alone(make_settings, tmp_path):
    path = tmp_path / "broker.db"
    opaque_only = [mcp(f"https://mcp.example.com/u/{OPAQUE}/sse")]
    hex_id = [mcp("https://mcp.example.com/servers/3f2b8c1e9a4d4e2b8f1a7c6d5e4b3a21/mcp")]
    known = [mcp(f"https://mcp.example.com/{OPENAI_KEY}/sse")]
    schema_four(path, {"job_opaque": opaque_only, "job_hex": hex_id, "job_known": known})

    store = Store(str(path))
    assert stored(store, "job_opaque") == (opaque_only, 0)
    assert stored(store, "job_hex") == (hex_id, 0)
    tools, flag = stored(store, "job_known")
    assert flag == 1 and tools == [mcp(f"https://mcp.example.com/{REDACTED}/sse")]
    store.close()

    clock = Clock(NOW + 60)
    sent: list[object] = []

    class Recording(FakeProvider):
        async def continue_(self, previous_vendor_id, request):
            sent.append(request.tools)
            return await super().continue_(previous_vendor_id, request)

    settings = make_settings(BROKER_DB_PATH=str(path))
    providers = {"fake": Recording(speed=1, clock=clock)}
    async with running(settings, providers=providers, clock=clock) as (client, _):
        # Job detail applies the full rules to what it shows; the row is unchanged.
        view = (await client.get("/jobs/job_opaque", headers=AUTH)).json()
        assert view["tools"] == [mcp(f"https://mcp.example.com/u/{REDACTED}/sse")]
        assert OPAQUE not in json.dumps(view)
        body = {"after_turn": 1, "input": "next"}
        accepted = await client.post("/jobs/job_opaque/continue", json=body, headers=AUTH)
        assert accepted.status_code == 202, accepted.text
        assert sent == [tuple(opaque_only)]  # resent exactly as stored
        refused = await client.post("/jobs/job_known/continue", json=body, headers=AUTH)
        assert refused.status_code == 409, refused.text


WORD_TEXT = (
    "api auth backup billing cache catalog client cluster config connector console "
    "customer dashboard data deploy document endpoint event export gateway graph handler "
    "history index internal inventory invoice ledger manager message metric model monitor "
    "network order payment pipeline platform policy portal product profile project proxy "
    "query queue region release report request resource router runtime sales schema "
    "search server service session settings storage stream support system task team "
    "template tenant tool tracker user vault worker workflow workspace get list create "
    "update fetch by for of to from with the my primary production staging"
)
SOFTWARE_WORDS = WORD_TEXT.split()


def test_measured_rates_on_seeded_samples():
    """Bounds on the module docstring's measurement, on smaller seeded samples."""
    rng = random.Random(20261129)

    def refused(value: str) -> bool:
        return bool(credential_paths([mcp(f"https://mcp.example.com/sse?s={encoded(value)}")]))

    for nbytes in (24, 30, 32, 48):
        keys = [base64.b64encode(rng.randbytes(nbytes)).decode() for _ in range(1000)]
        missed = sum(1 for key in keys if not refused(key))
        assert missed <= 5, (nbytes, missed)  # at most 0.5 percent

    names = []
    while len(names) < 1000:
        words = [w.capitalize() for w in rng.sample(SOFTWARE_WORDS, rng.randint(4, 8))]
        words.insert(rng.randint(1, len(words)), rng.choice(["V2", "V10", "2026", "3"]))
        name = "".join(words)
        if len(name) >= 32:
            names.append(name)
    wrongly = sum(1 for name in names if refused(name))
    assert wrongly <= 10, wrongly  # at most 1 percent
