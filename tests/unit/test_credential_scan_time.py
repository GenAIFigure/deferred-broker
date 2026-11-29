"""The credential scan of tool declarations takes time linear in their size.

The JWT rule used to be one more alternative of the known credential formats. From every
``eyJ`` after a ``-`` or ``_`` it read to the end of the run for the first dot, so a value
of ``-eyJ`` repeated took time quadratic in its length: about 18 seconds for one
declaration at the size limit, on the event loop at submit and again in job detail.

The time tests build declarations at the size limit. The differential tests compare every
decision and every redaction with the former single pattern, kept here as the reference,
over a seeded corpus and hand-written edge cases.
"""

from __future__ import annotations

import json
import random
import re
import time
from collections.abc import Iterator
from typing import Any

import pytest

from deferred_broker.tool_policy import (
    REDACTED,
    TOOLS_MAX_BYTES,
    check_tool_bounds,
    check_tools,
    credential_paths,
    redact_tool_credentials,
    secret_like,
    tools_for_view,
)

# CPU seconds for one call at the size limit. Measured on 3.12 for the shapes below: at
# most 0.12 s per call with the scan as it is, 17.6 s or more with the former pattern.
SECONDS_AT_THE_LIMIT = 2.0

# The former pattern, unchanged: the scan must decide and redact exactly like it.
FORMER_KNOWN_TOKEN = re.compile(
    r"(?<![A-Za-z0-9])(?:"
    r"sk-[A-Za-z0-9_-]{32,}"
    r"|[rs]k_(?:live|test)_[A-Za-z0-9]{16,}"
    r"|whsec_[A-Za-z0-9+/=]{16,}"
    r"|gh[pousr]_[A-Za-z0-9]{30,}"
    r"|github_pat_[A-Za-z0-9_]{30,}"
    r"|glpat-[A-Za-z0-9_-]{20,}"
    r"|xox[abposre]-[A-Za-z0-9-]{10,}"
    r"|xapp-[A-Za-z0-9-]{10,}"
    r"|(?:AKIA|ASIA)[A-Z0-9]{16}"
    r"|AIza[A-Za-z0-9_-]{35}"
    r"|ya29\.[A-Za-z0-9_-]{20,}"
    r"|hf_[A-Za-z0-9]{30,}"
    r"|npm_[A-Za-z0-9]{36}"
    r"|pypi-[A-Za-z0-9_-]{50,}"
    r"|shp(?:at|ss|ca|pa)_[a-fA-F0-9]{32}"
    r"|SG\.[A-Za-z0-9_-]{16,}\.[A-Za-z0-9_-]{16,}"
    r"|eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]*"
    r")"
)
FORMER_JWT = re.compile(
    r"(?<![A-Za-z0-9])eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]*"
)

FUNCTION = {"type": "function", "name": "lookup"}
MCP = {"type": "mcp", "server_label": "docs"}

# A made-up token of the JWT shape (header, payload, signature).
JWT = (
    "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9"
    ".eyJzdWIiOiJ1c2VyLTQyIiwiaWF0IjoxNzAwMDAwMDAwfQ"
    ".Wb7t2Kx9QpLm4Vn8Rc1Df6Gh3Js5Ak0YuEo"
)
TEN = "0123456789"


def former_decision(text: str) -> bool:
    return FORMER_KNOWN_TOKEN.search(text) is not None


def former_redaction(text: str) -> str:
    return FORMER_KNOWN_TOKEN.sub(REDACTED, text) if former_decision(text) else text


def at_the_limit(
    tool: dict[str, str], key: str, prefix: str, unit: str, suffix: str
) -> list[dict[str, str]]:
    """``[tool]`` with ``key`` set to prefix, unit repeated and suffix, at the size limit."""

    def size(value: str) -> int:
        compact = json.dumps([{**tool, key: value}], separators=(",", ":"), ensure_ascii=False)
        return len(compact.encode())

    room = TOOLS_MAX_BYTES - size(prefix + suffix)
    value = prefix + (unit * (room // len(unit) + 1))[:room] + suffix
    assert size(value) == TOOLS_MAX_BYTES
    return [{**tool, key: value}]


# Values that start a JWT check at every fourth character of one long run. In a
# description only the known formats apply (the value is admitted); in a URL the opaque
# rule refuses the run as well.
SHAPES = {
    "description -eyJ": (FUNCTION, "description", "", "-eyJ", "", False),
    "description _eyJ": (FUNCTION, "description", "", "_eyJ", "", False),
    "description -eyJ, one dot": (FUNCTION, "description", "", "-eyJ", "." + TEN, False),
    "server_url path -eyJ": (MCP, "server_url", "https://mcp.example.com/", "-eyJ", "", True),
    "server_url path _eyJ": (MCP, "server_url", "https://mcp.example.com/", "_eyJ", "", True),
    "server_url query _eyJ": (
        MCP,
        "server_url",
        "https://mcp.example.com/sse?q=",
        "_eyJ",
        "",
        True,
    ),
}


def cpu_seconds(call: Any, *args: Any) -> tuple[float, Any]:
    started = time.process_time()
    result = call(*args)
    return time.process_time() - started, result


@pytest.mark.parametrize(
    ("tool", "key", "prefix", "unit", "suffix", "refused"),
    list(SHAPES.values()),
    ids=list(SHAPES),
)
def test_a_declaration_at_the_size_limit_is_scanned_in_time(
    tool, key, prefix, unit, suffix, refused
):
    tools = at_the_limit(tool, key, prefix, unit, suffix)
    assert check_tool_bounds(tools) is None

    seconds, problem = cpu_seconds(check_tools, tools)
    assert seconds < SECONDS_AT_THE_LIMIT, f"check_tools took {seconds:.2f} s"
    assert (problem is not None) is refused

    # Job detail applies the same rules again to what a stored row holds.
    seconds, shown = cpu_seconds(tools_for_view, tools)
    assert seconds < SECONDS_AT_THE_LIMIT, f"tools_for_view took {seconds:.2f} s"
    assert shown is not None
    assert credential_paths(shown) == []
    assert (shown != tools) is refused


# Pieces that meet at every boundary of the JWT rule: the letters of its start, dots, the
# two separators that admit a start inside a run, other characters, runs of 9 and 10, and
# the start of every other format with enough characters to complete it.
PIECES = (
    "e",
    "y",
    "J",
    "eyJ",
    "eyJ",
    "-eyJ",
    "_eyJ",
    ".",
    ".",
    "-",
    "_",
    "a",
    "Z",
    "k",
    "0",
    "9",
    " ",
    "/",
    "+",
    "=",
    "abcdefghi",
    TEN,
    "ABCDEFGHIJ",
    "x" * 16,
    "f" * 32,
    "A" * 16,
    "sk-",
    "sk_live_",
    "rk_test_",
    "whsec_",
    "ghp_",
    "github_pat_",
    "glpat-",
    "xoxb-",
    "xapp-",
    "AKIA",
    "ASIA",
    "AIza",
    "ya29.",
    "hf_",
    "npm_",
    "pypi-",
    "shpat_",
    "SG.",
)
RUN_CHARACTERS = "aZ09-_"


def random_texts(rng: random.Random, count: int) -> Iterator[str]:
    for _ in range(count):
        yield "".join(rng.choice(PIECES) for _ in range(rng.randint(0, 40)))


def jwt_like_texts(rng: random.Random, count: int) -> Iterator[str]:
    """Near misses and hits: parts of 8 to 12 characters, dots left out, odd neighbours."""

    def run(low: int, high: int) -> str:
        return "".join(rng.choice(RUN_CHARACTERS) for _ in range(rng.randint(low, high)))

    for _ in range(count):
        parts = [
            rng.choice(["", "-", "_", "x", "7", ".", "/", " ", "sk-", "a-", "1_", "-eyJ"]),
            rng.choice(["eyJ", "eyJ", "eyJ", "eyj", "eJ"]),
            run(8, 12),
            rng.choice([".", ".", ".", "", "-eyJ" + run(8, 11) + "."]),
            run(8, 12),
            rng.choice([".", ".", ".", "", "-"]),
            run(0, 4),
        ]
        if rng.random() < 0.3:
            parts.append(rng.choice(PIECES) + run(0, 12))
        yield "".join(parts)


def corpus() -> list[str]:
    rng = random.Random(20261129)
    return [*random_texts(rng, 10_000), *jwt_like_texts(rng, 10_000)]


CORPUS = corpus()

# (text, expected): the former pattern decides each the same way (checked below too).
EDGES = [
    (JWT, True),
    (f"-{JWT}", True),
    (f"_{JWT}", True),
    (f".{JWT}", True),
    (f"a.{JWT}", True),
    (f"token {JWT} here", True),
    (f"x{JWT}", False),  # after a letter
    (f"7{JWT}", False),  # after a digit
    (f"eyJ{TEN}.{TEN}.", True),  # parts of exactly 10, empty signature
    (f"eyJ{TEN[:9]}.{TEN}.sig", False),  # first part of 9
    (f"eyJ{TEN}.{TEN[:9]}.sig", False),  # second part of 9
    (f"eyJ{TEN}.{TEN}", False),  # no second dot
    (f"eyJ{TEN}.{TEN}-sig", False),
    (f"eyJ{TEN}..{TEN}.", False),
    ("-eyJ" * 50 + f".{TEN}.", True),  # many starts in one run
    ("_eyJ" * 50 + f".{TEN}.", True),
    ("-eyJ" * 50 + f".{TEN}", False),
    ("-eyJ" * 50, False),
    (f"xeyJ{TEN}-eyJ{TEN}.{TEN}.s", True),  # the second start, after "-"
    (f"xeyJ{TEN}eyJ{TEN}.{TEN}.s", False),  # each start after a letter or digit
    (f"-eyJ{TEN[:9]}-eyJ.{TEN}.", True),  # a start with 10 more of its run, not of its part
    (f"a-eyJ{TEN[:9]}.{TEN}.", False),  # the only start has 9 after it
    (f"---eyJ{TEN}.{TEN}.", True),
    (f"\u00e9{JWT}", True),  # a letter outside ASCII is not one of the run
    (f"eyJ{TEN[:5]}\u00e9{TEN}.{TEN}.", False),
    (f"eyJ{TEN}.{TEN}.{TEN}.{TEN}", True),
    # Other formats next to, around and inside a JWT, where the leftmost match wins.
    (f"sk-{'a' * 30}_eyJ{TEN}" + f".eyJ{TEN}" * 3 + ".x", True),
    (f"sk_live_eyJ{'a' * 16}.{TEN}.x", True),
    (f"sk_live_{'a' * 16}-eyJ{TEN}.{TEN}.x", True),
    (f"-eyJ{TEN}.sk-{'a' * 40}.x", True),
    (f"SG.{'a' * 16}.eyJ{TEN}.{TEN}.x", True),
    (f"AKIA{'A' * 16}-eyJ{TEN}.{TEN}.x", True),
    (f"ya29.{'a' * 20}-eyJ{TEN}.{TEN}", True),
    ("eyJ", False),
    ("", False),
]
# A URL holding a JWT, and the URL job detail shows (as 276d90d showed it).
URL_EDGES = [
    (f"https://mcp.example.com/{JWT}/sse", "https://mcp.example.com/REDACTED/sse"),
    (f"https://mcp.example.com/sse?session={JWT}", "https://mcp.example.com/sse?session=REDACTED"),
    (
        f"https://mcp.example.com/sse?a=1&session={JWT}&b=2",
        "https://mcp.example.com/sse?a=1&session=REDACTED&b=2",
    ),
    (f"https://mcp.example.com/sse#{JWT}", "https://mcp.example.com/sse#REDACTED"),
    (f"https://mcp.example.com/sse#session={JWT}", "https://mcp.example.com/sse#session=REDACTED"),
    (f"https://mcp.example.com/a-{JWT}", "https://mcp.example.com/REDACTED"),
]


def test_the_corpus_reaches_the_jwt_rule():
    jwt_hits = sum(FORMER_JWT.search(text) is not None for text in CORPUS)
    other_hits = sum(former_decision(text) and FORMER_JWT.search(text) is None for text in CORPUS)
    # Hits and near misses both, so the comparisons below are not decided by either alone.
    assert len(CORPUS) // 20 < jwt_hits < len(CORPUS) // 2
    assert other_hits > len(CORPUS) // 20


@pytest.mark.parametrize(("text", "expected"), EDGES)
def test_edge_cases_decide_as_before(text, expected):
    assert former_decision(text) is expected
    assert secret_like(text) is expected
    tool = {**FUNCTION, "description": text}
    assert redact_tool_credentials([tool]) == [{**tool, "description": former_redaction(text)}]


@pytest.mark.parametrize(("url", "expected"), URL_EDGES)
def test_a_jwt_in_a_url_is_refused_and_redacted(url, expected):
    assert former_decision(url) is True
    assert secret_like(url) is True
    for tool, key in ((MCP, "server_url"), (FUNCTION, "description")):
        declaration = {**tool, key: url}
        assert credential_paths([declaration]) == [f"tools[0].{key}"]
        shown = tools_for_view([declaration])
        assert shown is not None
        assert credential_paths(shown) == []
        assert shown == [{**declaration, key: expected}]
        assert JWT not in json.dumps(shown)


def test_every_decision_matches_the_former_pattern():
    differ = [text for text in CORPUS if secret_like(text) is not former_decision(text)]
    assert differ == []


def test_every_redaction_matches_the_former_pattern():
    differ = []
    for text in CORPUS:
        tool = {**FUNCTION, "description": text}
        if redact_tool_credentials([tool]) != [{**tool, "description": former_redaction(text)}]:
            differ.append(text)
    assert differ == []
