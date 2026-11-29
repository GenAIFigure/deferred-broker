"""The credential check and the job detail redaction of tool declarations stay small in
memory, and decide, name and redact exactly as before.

The walk over a declaration used to build the full path string of every field, and held
the paths of all children of a container at once. Each path repeats every key above it,
and a key that is not a plain name is written escaped (up to 10 characters for one
character of 4 bytes in JSON), so the memory grew with the depth times the key length
times the number of fields. One admitted declaration at the size limit, 63 objects keyed
by 64 private use characters around a list of integers (64 levels), took about 4.7 GiB at
submit and again on every read of the job's detail.

The memory tests build admitted declarations at the size and depth limits and compare the
peak with what parsing the same JSON takes. The differential tests compare every path,
refusal message and redaction with the former walk, kept here as the reference. The rules
that decide whether a field or value carries a credential are not changed by this and are
used from the module; the URL parse they use is compared with ``urlsplit`` apart.
"""

from __future__ import annotations

import gc
import json
import random
import tracemalloc
from collections.abc import Callable, Iterator
from typing import Any
from urllib.parse import urlsplit

import pytest

from deferred_broker import tool_policy
from deferred_broker.tool_policy import (
    REDACTED,
    TOOLS_MAX_BYTES,
    TOOLS_MAX_DEPTH,
    check_tool_bounds,
    check_tools,
    credential_paths,
    nesting_depth,
    redact_tool_credentials,
    tools_for_view,
)

MIB = 1024 * 1024
# A plain name: the path segment is the name after a dot.
PLAIN_KEY = "k" + "a" * 63
# Private use characters: 4 bytes each in JSON, written as \U000f0000 in a path segment.
ESCAPED_KEY = chr(0xF0000) * 64


def compact(tools: list[Any]) -> str:
    return json.dumps(tools, separators=(",", ":"), ensure_ascii=False)


def chain(key: str, levels: int, bottom: Any) -> dict[str, Any]:
    node: Any = bottom
    for _ in range(levels):
        node = {key: node}
    return node


def at_the_limit(build: Callable[[int], list[Any]]) -> list[Any]:
    """The largest ``build(n)`` within the size limit, parsed back from its JSON."""
    low, high = 0, 1
    while len(compact(build(high)).encode()) <= TOOLS_MAX_BYTES:
        high *= 2
    while low + 1 < high:
        middle = (low + high) // 2
        if len(compact(build(middle)).encode()) <= TOOLS_MAX_BYTES:
            low = middle
        else:
            high = middle
    return json.loads(compact(build(low)))


# Admitted declarations at the size and depth limits: 63 objects around a list at the
# deepest level, or 62 around a list of empty lists or a wide object.
SHAPES: dict[str, tuple[Callable[[int], list[Any]], bool]] = {
    "plain keys, integers": (lambda n: [chain(PLAIN_KEY, TOOLS_MAX_DEPTH - 1, [0] * n)], False),
    "escaped keys, integers": (
        lambda n: [chain(ESCAPED_KEY, TOOLS_MAX_DEPTH - 1, [0] * n)],
        False,
    ),
    "escaped keys, empty lists": (
        lambda n: [chain(ESCAPED_KEY, TOOLS_MAX_DEPTH - 2, [[] for _ in range(n)])],
        False,
    ),
    "escaped keys, wide object": (
        lambda n: [chain(ESCAPED_KEY, TOOLS_MAX_DEPTH - 2, {f"{i:x}": 0 for i in range(n)})],
        False,
    ),
    # Refused: every element is a URL with userinfo, so every element is a finding.
    "escaped keys, URL findings": (
        lambda n: [chain(ESCAPED_KEY, TOOLS_MAX_DEPTH - 1, ["a://@"] * n)],
        True,
    ),
    "flat integers": (lambda n: [{"type": "function", "v": [0] * n}], False),
}


def peak_of(call: Callable[[], Any]) -> tuple[int, Any]:
    """The peak traced while ``call`` runs, over what was traced before it."""
    started = not tracemalloc.is_tracing()
    if started:
        tracemalloc.start()
    try:
        tracemalloc.reset_peak()
        before, _ = tracemalloc.get_traced_memory()
        result = call()
        _, peak = tracemalloc.get_traced_memory()
    finally:
        if started:
            tracemalloc.stop()
    return peak - before, result


@pytest.fixture(scope="module", params=list(SHAPES), ids=list(SHAPES))
def at_limit(request: pytest.FixtureRequest) -> tuple[list[Any], bool, int]:
    build, refused = SHAPES[request.param]
    tools = at_the_limit(build)
    assert len(compact(tools).encode()) > TOOLS_MAX_BYTES - 8
    assert check_tool_bounds(tools) is None
    body = compact(tools)
    parse, _ = peak_of(lambda: json.loads(body))
    return tools, refused, parse


def test_the_credential_check_at_the_limits_stays_small_in_memory(at_limit):
    tools, refused, parse = at_limit
    peak, problem = peak_of(lambda: check_tools(tools))
    assert (problem is not None) is refused
    # Measured at most 0.6 MiB, the five named paths of about 40,000 characters each; it
    # was up to 4.7 GiB.
    assert peak < 2 * MIB, f"check_tools {peak / MIB:.1f} MiB, parse {parse / MIB:.1f} MiB"


def test_job_detail_at_the_limits_stays_small_in_memory(at_limit):
    tools, _, parse = at_limit
    peak, shown = peak_of(lambda: tools_for_view(tools))
    assert shown is not None
    # The view is a copy with its redactions, so it may take a small multiple of what the
    # parse takes. Measured at most 2.8 times the parse; it was up to 4.7 GiB.
    assert peak < 3 * parse + MIB, f"tools_for_view {peak / MIB:.1f} MiB, parse {parse / MIB:.1f}"


def test_the_refusal_names_five_paths_and_counts_the_rest():
    tools = at_the_limit(SHAPES["escaped keys, URL findings"][0])
    count = len(leaf(tools[0]))
    prefix = "tools[0]" + ("[" + repr(ESCAPED_KEY) + "]") * (TOOLS_MAX_DEPTH - 1)
    shown = ", ".join(f"{prefix}[{j}]" for j in range(5))
    assert check_tools(tools) == (
        f"tool declarations must not carry credentials: {shown} and {count - 5} more. Remove "
        "authorization values, headers, keys and tokens, and credentials in URLs"
    )


def leaf(node: Any) -> Any:
    while isinstance(node, dict):
        (node,) = node.values()
    return node


def test_the_depth_count_of_a_wide_declaration_stays_small_in_memory():
    # The body limit of the API is larger than the declaration limit, and the bounds are
    # checked on the whole body: one tool with a list of 500,000 integers (1 MB).
    tool = json.loads(compact([{"type": "function", "v": [0] * 500_000}]))[0]
    peak, depth = peak_of(lambda: nesting_depth(tool))
    assert depth == 2
    # It held one entry per element (about 31 MiB here).
    assert peak < MIB, f"nesting_depth {peak / MIB:.1f} MiB"


def test_no_declaration_url_is_kept_after_the_check():
    # urllib.parse.urlsplit keeps its last 128 results, so each checked URL stayed alive
    # after its request: up to 64 MiB, or 256 MiB with non-BMP characters, and job detail
    # checks the stored declarations again on every read. Half of the URLs here carry
    # userinfo, so job detail parses them again to redact them.
    room = TOOLS_MAX_BYTES - 200

    def check(i: int) -> None:
        path = f"mcp.example.com/{i}/" + "a" * room
        clean = [{"type": "mcp", "server_label": "docs", "server_url": f"https://{path}"}]
        assert check_tools(clean) is None
        assert tools_for_view(clean) == clean
        leaky = [{"type": "mcp", "server_label": "docs", "server_url": f"https://u:p@{path}"}]
        assert check_tools(leaky) is not None
        assert tools_for_view(leaky) == clean

    check(-1)
    gc.collect()
    started = not tracemalloc.is_tracing()
    if started:
        tracemalloc.start()
    try:
        before, _ = tracemalloc.get_traced_memory()
        for i in range(16):
            check(i)
        gc.collect()
        after, _ = tracemalloc.get_traced_memory()
    finally:
        if started:
            tracemalloc.stop()
    # It kept about 16 MiB here.
    assert after - before < MIB, f"{(after - before) / MIB:.1f} MiB kept"


URLS = [
    "https://mcp.example.com/sse",
    " https://u:p@mcp.example.com/a%2Fb/sse?token=x&y#frag=1 ",
    "https://[::1]:8080/x",
    "https://[::1/x",
    "http://[bad",
    "https://h\u0080st.example/",
    "https://\uff20evil.example/",
    "a://@",
    "//no-scheme.example/x",
    "mailto:someone@example.com",
    "https://h.example:99999/",
    "https://h.example/" + chr(0x1F600) * 3,
    "",
]


@pytest.mark.parametrize("url", URLS)
def test_the_uncached_parse_matches_urlsplit(url):
    def outcome(split: Callable[[str], Any]) -> Any:
        try:
            parts = split(url)
            return parts, parts.port if parts.netloc else None
        except ValueError as exc:
            return "ValueError", str(exc)

    assert outcome(tool_policy._urlsplit) == outcome(urlsplit)
    assert not hasattr(tool_policy._urlsplit, "cache_info")


# The former walk and what was built on it, unchanged: the module must decide, name and
# redact exactly like this.


def former_segment(key: str) -> str:
    import re

    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", key):
        return f".{key}"
    return "[" + repr(key[:64]) + "]"


def former_walk(tools: list[Any]) -> Iterator[tuple[str, str, Any, Any, Any]]:
    stack: list[tuple[str, Any]] = [(f"tools[{i}]", tool) for i, tool in enumerate(tools)]
    stack.reverse()
    while stack:
        path, node = stack.pop()
        children: list[tuple[str, Any]] = []
        if isinstance(node, dict):
            for key, value in node.items():
                child = path + former_segment(str(key))
                yield child, str(key), node, key, value
                if not tool_policy._schema_key(str(key)) and not tool_policy._credential_field(
                    str(key), node
                ):
                    children.append((child, value))
        elif isinstance(node, list):
            for j, value in enumerate(node):
                child = f"{path}[{j}]"
                yield child, "", node, j, value
                children.append((child, value))
        stack.extend(reversed(children))


def former_credential_paths(tools: list[Any] | None) -> list[str]:
    return [
        path
        for path, name, container, _, value in former_walk(tools or [])
        if (tool_policy._credential_field(name, container) and not tool_policy._empty(value))
        or tool_policy._url_value(name, value)
        or tool_policy._bearer_value(value)
        or tool_policy._token_value(value)
    ]


def former_check_tools(tools: list[Any] | None) -> str | None:
    paths = former_credential_paths(tools)
    if not paths:
        return None
    shown = ", ".join(paths[:5])
    more = f" and {len(paths) - 5} more" if len(paths) > 5 else ""
    return (
        f"tool declarations must not carry credentials: {shown}{more}. Remove "
        "authorization values, headers, keys and tokens, and credentials in URLs"
    )


def former_copy(value: Any) -> Any:
    if not isinstance(value, dict | list):
        return value
    root: Any = {} if isinstance(value, dict) else []
    stack: list[tuple[Any, Any]] = [(value, root)]
    while stack:
        source, target = stack.pop()
        items = source.items() if isinstance(source, dict) else enumerate(source)
        for key, item in items:
            child: Any = item
            if isinstance(item, dict | list):
                child = {} if isinstance(item, dict) else []
                stack.append((item, child))
            if isinstance(target, dict):
                target[key] = child
            else:
                target.append(child)
    return root


def former_redact(tools: list[Any] | None) -> list[Any] | None:
    if tools is None:
        return None
    result: list[Any] = former_copy(tools)
    removals: list[tuple[dict[str, Any], Any]] = []
    replacements: list[tuple[Any, Any, str]] = []
    for _, name, container, slot, value in former_walk(result):
        if tool_policy._credential_field(name, container) and isinstance(container, dict):
            removals.append((container, slot))
        elif tool_policy._url_value(name, value):
            replacements.append((container, slot, tool_policy._redact_url(value)))
        elif tool_policy._bearer_value(value):
            replacements.append((container, slot, REDACTED))
        elif tool_policy._token_value(value):
            replacements.append((container, slot, tool_policy._redact_known(value)))
    for container, slot, new in replacements:
        container[slot] = new
    for parent, key in removals:
        parent.pop(key, None)
    return result


def former_nesting_depth(value: Any) -> int:
    deepest = 0
    stack: list[tuple[Any, int]] = [(value, 0)]
    while stack:
        node, depth = stack.pop()
        if isinstance(node, dict):
            children: Any = node.values()
        elif isinstance(node, list):
            children = node
        else:
            continue
        depth += 1
        deepest = max(deepest, depth)
        if depth > TOOLS_MAX_DEPTH:
            return depth
        stack.extend((child, depth) for child in children)
    return deepest


def former_tools_for_view(tools: list[Any] | None) -> list[Any] | None:
    shown = former_redact(tools)
    if shown is None:
        return None
    for i, tool in enumerate(shown):
        if former_nesting_depth(tool) > TOOLS_MAX_DEPTH:
            kind = tool.get("type") if isinstance(tool, dict) else None
            shown[i] = {
                "type": kind if isinstance(kind, str) else None,
                "omitted": (
                    f"this declaration nests more than {TOOLS_MAX_DEPTH} levels deep; it is "
                    "stored and sent unchanged but not shown"
                ),
            }
    return shown


JWT = (
    "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9"
    ".eyJzdWIiOiJ1c2VyLTQyIiwiaWF0IjoxNzAwMDAwMDAwfQ"
    ".Wb7t2Kx9QpLm4Vn8Rc1Df6Gh3Js5Ak0YuEo"
)
KEYS = [
    "type",
    "name",
    "description",
    "server_label",
    "server_url",
    "url",
    "endpoint",
    "image_url",
    "authorization",
    "Authorization",
    "headers",
    "api_key",
    "apiKey",
    "token",
    "key",
    "value",
    "parameters",
    "inputSchema",
    "parametersJsonSchema",
    "config",
    "items",
    "",
    "0",
    "with space",
    "a-b",
    "k" * 70,
    "_" + "x" * 63,
    "\x7f",
    chr(0xF0000) * 3,
    "caf\u00e9",
    "it's",
    'say "hi"',
]
STRINGS = [
    "",
    "plain text",
    REDACTED,
    "Bearer abcdefgh12345678",
    "bearer short",
    "https://mcp.example.com/sse",
    "https://user:pw@mcp.example.com/sse",
    "https://m.example/sse?token=abc&x=1",
    "https://m.example/sse?token=",
    "https://m.example/" + "Ab3" * 12 + "/sse#sig=x",
    "a://@",
    "data:image/png;base64,AAAA",
    "sk-" + "A1" * 20,
    "AKIAIOSFODNN7EXAMPLE",
    JWT,
    "see https://x.example/?key=1 here",
    "region",
    "eq",
]


def random_value(rng: random.Random, depth: int) -> Any:
    roll = rng.random()
    if depth <= 0 or roll < 0.35:
        return rng.choice([rng.choice(STRINGS), rng.choice(STRINGS), None, 0, 1.5, True, [], {}])
    if roll < 0.6:
        return [random_value(rng, depth - 1) for _ in range(rng.randint(0, 5))]
    if roll < 0.66:
        # An attribute filter: its "key" names an attribute, not a credential.
        return {
            "type": rng.choice(["eq", "in", "x"]),
            "key": rng.choice(["region", "sk-" + "B2" * 20, ""]),
            "value": random_value(rng, 0),
        }
    return {rng.choice(KEYS): random_value(rng, depth - 1) for _ in range(rng.randint(0, 6))}


def random_tools(rng: random.Random) -> list[Any] | None:
    roll = rng.random()
    if roll < 0.02:
        return None
    tools = [random_value(rng, rng.randint(0, 7)) for _ in range(rng.randint(0, 4))]
    if roll < 0.1 and tools:
        # Near and past the depth limit, so job detail shows a placeholder for some.
        tools[0] = chain(
            rng.choice(KEYS), rng.randint(TOOLS_MAX_DEPTH - 3, TOOLS_MAX_DEPTH + 3), tools[0]
        )
    return tools


SHARED = {"token": "x", "url": "a://@", "keep": [1, {"bearer": "Bearer abcdefgh1234"}]}
EDGE_CASES: list[Any] = [
    None,
    [],
    [1, "x", None, ["https://u:p@h.example/"]],
    [{1: {"token": "x"}, "1": {"url": "a://@"}}],
    [{"type": "function", "parameters": {"token": {"type": "string"}}, "headers": {}}],
    [{"items": ["a://@"] * 12, "headers": {"X": "y"}}],
    [{"a" * 200: {"\x00\n": [{"apiKey": "v"}]}}],
    [chain("a", 200, {"token": "x", "keep": 1})],
    [{"type": "eq", "key": "region", "value": "us"}, {"type": "x", "key": "region"}],
    # One object reached through three paths.
    [{"a": SHARED, "b": [SHARED, SHARED], "c": {"url": "https://u:p@h.example/"}}],
]


def exact(value: Any) -> str:
    # repr keeps key order and key types, so an int key and a str key "1" differ.
    return repr(value)


def differences(tools: Any) -> list[str]:
    before = exact(tools)
    found = []
    if credential_paths(tools) != former_credential_paths(tools):
        found.append("paths")
    if check_tools(tools) != former_check_tools(tools):
        found.append("message")
    if exact(redact_tool_credentials(tools)) != exact(former_redact(tools)):
        found.append("redaction")
    if exact(tools_for_view(tools)) != exact(former_tools_for_view(tools)):
        found.append("view")
    if any(nesting_depth(tool) != former_nesting_depth(tool) for tool in tools or []):
        found.append("depth")
    if exact(tools) != before:
        found.append("input changed")
    return found


@pytest.mark.parametrize("index", range(len(EDGE_CASES)))
def test_edge_cases_match_the_former_walk(index):
    assert differences(EDGE_CASES[index]) == []


def test_generated_declarations_match_the_former_walk():
    rng = random.Random(20261129)
    mismatches = []
    findings = 0
    for _ in range(3000):
        tools = random_tools(rng)
        findings += len(former_credential_paths(tools))
        found = differences(tools)
        if found:
            mismatches.append((found, exact(tools)[:300]))
    assert mismatches == []
    # The corpus has findings to name, not only clean declarations.
    assert findings > 3000
