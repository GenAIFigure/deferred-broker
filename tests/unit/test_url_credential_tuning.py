"""The opaque URL credential rule: percent-encoded standard base64 secrets are one run
and refused, commit and content hashes and CamelCase names with digits are accepted, and
``data:`` URLs are content."""

from __future__ import annotations

import base64
import json
import random
from urllib.parse import quote

import pytest
from conftest import AUTH, running

from deferred_broker.providers.fake import FakeProvider
from deferred_broker.tool_policy import (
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
