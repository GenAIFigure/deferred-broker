"""Tool declarations must not carry credentials.

A caller's tool declarations are stored with the job and returned in job detail
to every holder of the broker token, so a credential inside one (an MCP
``authorization`` value, authentication ``headers``, a key in a server URL)
would be stored and shown in plaintext. The broker refuses such declarations at
submit and never returns such fields from rows stored by older versions.

Shapes the adapters pass through (``providers/openai.py``, ``providers/google.py``):
OpenAI Responses tools such as ``function`` and the remote ``mcp`` tool
(``server_url``, ``authorization``, ``headers``), and Google Interactions tools
such as ``function`` and ``mcp_server`` (``url``, ``headers``). The check is by
field name, so it covers tool types the broker does not know by name.

Only configuration objects are inspected. Schema fields (``parameters``,
``input_schema`` and the like, in any spelling such as Google's
``parametersJsonSchema``) describe the function's own arguments, where a property
called ``token`` or ``password`` is legitimate, so they are skipped.

A URL counts as carrying a credential when it has userinfo or a credential-named
query or fragment parameter (``token``, ``key``, ``sig``, ``X-Goog-Signature`` and
the like). URL-named fields are checked whatever their value looks like; any other
string, list elements included, is checked when its whole value is an absolute URL.

Limits: the check is by name and shape, a guard against accidental disclosure, not
a guarantee. A token embedded in a URL path (``https://host/<token>/sse``) or in a
field with an unremarkable name is not detected: a long opaque path segment is also
how many ordinary ids look, so treating one as a credential would refuse valid tools.

Declarations are also bounded in size and nesting (``check_tool_bounds``): they are
stored, resent on every turn and returned in job detail, and a declaration nested a
few hundred levels deep can be stored but never serialised again.
"""

from __future__ import annotations

import copy
import json
import re
from collections.abc import Iterator
from typing import Any
from urllib.parse import parse_qsl, quote, urlencode, urlsplit, urlunsplit

# Values under these keys are JSON schemas or grammars, not configuration. Compared
# after normalising like credential names, so camelCase spellings match too.
SCHEMA_KEYS = frozenset(
    {
        "parameters",
        "parameters_json_schema",
        "input_schema",
        "output_schema",
        "response_schema",
        "response_json_schema",
        "json_schema",
        "schema",
    }
)
_SCHEMA_NAMES = frozenset(re.sub(r"[^a-z0-9]", "", key) for key in SCHEMA_KEYS)
# Compared after lowercasing and removing everything but letters and digits, so
# ``api_key``, ``API-Key`` and ``apiKey`` are one name.
_CREDENTIAL_NAMES = frozenset(
    {
        "auth",
        "authorization",
        "proxyauthorization",
        "headers",
        "header",
        "httpheaders",
        "apikey",
        "accesstoken",
        "refreshtoken",
        "idtoken",
        "token",
        "secret",
        "clientsecret",
        "password",
        "passwd",
        "bearer",
        "credential",
        "credentials",
        "cookie",
        "cookies",
        "privatekey",
        "key",
    }
)
_CREDENTIAL_SUFFIXES = (
    "token",
    "secret",
    "password",
    "passwd",
    "apikey",
    "credential",
    "credentials",
    "privatekey",
    "accesskey",
    "subscriptionkey",
    "headers",
)
_CREDENTIAL_PARTS = ("authorization", "apikey", "secret", "password", "credential", "bearer")
# Query parameter names that commonly carry a credential in a URL, on top of the above:
# signed-URL parameters (Google Cloud Storage X-Goog-*, AWS SigV4 X-Amz-*, Azure SAS
# ``sig``), OAuth ``code`` and bearer ``jwt`` values.
_QUERY_CREDENTIAL_NAMES = frozenset(
    {
        "key",
        "code",
        "sig",
        "signature",
        "sas",
        "jwt",
        "xgoogsignature",
        "xgoogcredential",
        "xamzsignature",
        "xamzcredential",
    }
)
_QUERY_CREDENTIAL_SUFFIXES = ("signature",)
# A whole string value that is an absolute URL, under a key of any name or in a list.
_ABSOLUTE_URL = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*://\S+")
# OpenAI file_search attribute filters name the attribute in a field called ``key``
# ({"type": "eq", "key": "region", "value": "us"}); that ``key`` is not a credential.
_FILTER_TYPES = frozenset({"eq", "ne", "gt", "gte", "lt", "lte", "in", "nin"})
# A whole value of the form "Bearer <token>", under any key name.
_BEARER_VALUE = re.compile(r"bearer\s+[A-Za-z0-9._~+/=-]{8,}", re.IGNORECASE)
REDACTED = "REDACTED"
_MAX_REPORTED = 5
# Nesting levels of one tool declaration, the tool object being level 1, and of
# vendor_options. A strict OpenAI function schema may nest 10 schema levels, about 25
# JSON levels with its wrapper, so 64 leaves room; 1.2 failed from about 300 levels.
TOOLS_MAX_DEPTH = 64
# All tool declarations of a job as compact JSON (UTF-8). They are resent on every turn.
TOOLS_MAX_BYTES = 256 * 1024


def _normalise(name: str) -> str:
    return re.sub(r"[^a-z0-9]", "", name.lower())


def _schema_key(name: str) -> bool:
    return _normalise(name) in _SCHEMA_NAMES


def credential_name(name: str) -> bool:
    """True for a field or parameter name that usually holds a credential."""
    norm = _normalise(name)
    return (
        norm in _CREDENTIAL_NAMES
        or norm.endswith(_CREDENTIAL_SUFFIXES)
        or any(part in norm for part in _CREDENTIAL_PARTS)
    )


def _url_key(name: str) -> bool:
    norm = _normalise(name)
    return norm.endswith(("url", "uri")) or norm == "endpoint"


def _credential_param(name: str) -> bool:
    norm = _normalise(name)
    return (
        credential_name(name)
        or norm in _QUERY_CREDENTIAL_NAMES
        or norm.endswith(_QUERY_CREDENTIAL_SUFFIXES)
    )


def _credential_field(name: str, container: Any) -> bool:
    """A credential-named dict field, except the attribute name of a filter object."""
    if not name or not credential_name(name):
        return False
    if _normalise(name) == "key" and isinstance(container, dict):
        filter_type = container.get("type")
        if isinstance(filter_type, str) and filter_type in _FILTER_TYPES and "value" in container:
            return False
    return True


def _url_has_credentials(value: str) -> bool:
    """True for a URL with userinfo or a credential-named query or fragment parameter.

    A URL that does not parse counts as carrying one when it has an ``@`` or a ``?``,
    so a malformed value cannot slip past the check.
    """
    try:
        parts = urlsplit(value.strip())
        params = parse_qsl(parts.query, keep_blank_values=True)
        params += parse_qsl(parts.fragment, keep_blank_values=True)
    except ValueError:
        return "@" in value or "?" in value
    # An empty or already redacted value carries nothing.
    return "@" in parts.netloc or any(
        _credential_param(k) and v not in ("", REDACTED) for k, v in params
    )


def _segment(key: str) -> str:
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", key):
        return f".{key}"
    # Odd names are quoted and cut, so the error never carries a long caller string.
    return "[" + repr(key[:64]) + "]"


Container = dict[str, Any] | list[Any]


def _walk(tools: list[Any]) -> Iterator[tuple[str, str, Container, str | int, Any]]:
    """Yield ``(path, name, container, slot, value)`` for every configuration field.

    ``name`` is the key of a dict entry and empty for a list element. Values under
    schema keys are yielded (their key name counts) but not entered. Iterative, so a
    deeply nested declaration cannot exhaust the stack.
    """
    stack: list[tuple[str, Any]] = [(f"tools[{i}]", tool) for i, tool in enumerate(tools)]
    stack.reverse()
    while stack:
        path, node = stack.pop()
        children: list[tuple[str, Any]] = []
        if isinstance(node, dict):
            for key, value in node.items():
                child = path + _segment(str(key))
                yield child, str(key), node, key, value
                # A credential field is refused or dropped whole, so it is not entered.
                if not _schema_key(str(key)) and not _credential_field(str(key), node):
                    children.append((child, value))
        elif isinstance(node, list):
            for j, value in enumerate(node):
                child = f"{path}[{j}]"
                yield child, "", node, j, value
                children.append((child, value))
        stack.extend(reversed(children))


def _empty(value: Any) -> bool:
    # An empty or null field carries nothing, so it is not refused (it is still dropped
    # from job detail).
    return value is None or (isinstance(value, str | dict | list) and not value)


def _bearer_value(value: Any) -> bool:
    return isinstance(value, str) and _BEARER_VALUE.fullmatch(value.strip()) is not None


def _url_value(name: str, value: Any) -> bool:
    """A string that is (or, under a URL-named key, is meant as) a URL with a credential.

    Under a URL-named key every value is checked, so a malformed one cannot slip past.
    Any other string, a list element included, is checked when the whole value is an
    absolute URL, so prose that merely mentions a URL is not refused.
    """
    if not isinstance(value, str):
        return False
    if not (name and _url_key(name)) and _ABSOLUTE_URL.fullmatch(value.strip()) is None:
        return False
    return _url_has_credentials(value)


def credential_paths(tools: list[Any] | None) -> list[str]:
    """Paths such as ``tools[0].authorization`` of fields that carry a credential."""
    return [
        path
        for path, name, container, _, value in _walk(tools or [])
        if (_credential_field(name, container) and not _empty(value))
        or _url_value(name, value)
        or _bearer_value(value)
    ]


def nesting_depth(value: Any) -> int:
    """Levels of dicts and lists in ``value``; a scalar is 0. Iterative, no recursion.

    Stops at TOOLS_MAX_DEPTH + 1: a deeper value reports that, not its full depth.
    """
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
            # Deep enough to refuse; walking further only costs time.
            return depth
        stack.extend((child, depth) for child in children)
    return deepest


def check_tool_bounds(
    tools: list[Any] | None, vendor_options: dict[str, Any] | None = None
) -> str | None:
    """A rejection message naming the limit, or None. Never quotes a value."""
    for i, tool in enumerate(tools or []):
        if nesting_depth(tool) > TOOLS_MAX_DEPTH:
            return (
                f"tools[{i}] nests more than {TOOLS_MAX_DEPTH} levels deep; the limit is "
                f"{TOOLS_MAX_DEPTH} levels per tool declaration"
            )
    for key, value in (vendor_options or {}).items():
        # The value sits one level below the vendor_options object.
        if nesting_depth(value) + 1 > TOOLS_MAX_DEPTH:
            return (
                f"vendor_options{_segment(str(key))} nests more than {TOOLS_MAX_DEPTH} levels "
                f"deep; the limit is {TOOLS_MAX_DEPTH} levels"
            )
    if tools:
        size = len(json.dumps(tools, separators=(",", ":"), ensure_ascii=False).encode())
        if size > TOOLS_MAX_BYTES:
            return (
                f"tool declarations are {size} bytes as compact JSON; the limit is "
                f"{TOOLS_MAX_BYTES} bytes for all tools of a job"
            )
    return None


def check_tools(tools: list[Any] | None) -> str | None:
    """A rejection message naming the offending paths, or None. Never quotes a value."""
    paths = credential_paths(tools)
    if not paths:
        return None
    shown = ", ".join(paths[:_MAX_REPORTED])
    more = f" and {len(paths) - _MAX_REPORTED} more" if len(paths) > _MAX_REPORTED else ""
    return (
        f"tool declarations must not carry credentials: {shown}{more}. Remove "
        "authorization values, headers, keys and tokens, and credentials in URLs"
    )


def _redact_url(value: str) -> str:
    try:
        parts = urlsplit(value.strip())
        query = parse_qsl(parts.query, keep_blank_values=True)
        fragment = parse_qsl(parts.fragment, keep_blank_values=True)
    except ValueError:
        return REDACTED

    def scrub(params: list[tuple[str, str]]) -> str:
        cleaned = [(k, REDACTED if _credential_param(k) else v) for k, v in params]
        return urlencode(cleaned, quote_via=quote)

    netloc = parts.netloc.rsplit("@", 1)[-1]
    return urlunsplit(
        (
            parts.scheme,
            netloc,
            parts.path,
            scrub(query) if query else parts.query,
            scrub(fragment) if fragment else parts.fragment,
        )
    )


def redact_tool_credentials(tools: list[Any] | None) -> list[Any] | None:
    """A copy of ``tools`` without credential fields; the input is not changed.

    Credential-named fields are removed, credentials in URL fields and
    ``Bearer ...`` values are replaced by ``REDACTED``. Schema fields stay as they
    are. For job detail, and for scrubbing rows stored before the submit check.
    """
    if tools is None:
        return None
    result = copy.deepcopy(tools)
    removals: list[tuple[dict[str, Any], Any]] = []
    replacements: list[tuple[Container, str | int, str]] = []
    # Edits are applied after the walk, so the walk sees a stable tree.
    for _, name, container, slot, value in _walk(result):
        if _credential_field(name, container) and isinstance(container, dict):
            removals.append((container, slot))
        elif _url_value(name, value):
            replacements.append((container, slot, _redact_url(value)))
        elif _bearer_value(value):
            replacements.append((container, slot, REDACTED))
    for container, slot, new in replacements:
        container[slot] = new  # type: ignore[index]
    for parent, key in removals:
        parent.pop(key, None)
    return result
