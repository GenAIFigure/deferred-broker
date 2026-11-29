"""Tool declarations must not carry credentials.

A caller's tool declarations are stored with the job and returned in job detail
to every holder of the broker token, so a credential inside one (an MCP
``authorization`` value, authentication ``headers``, a key in a server URL)
would be stored and shown in plaintext. The broker refuses such declarations at
submit, and job detail applies the same rules again to what it shows.

Shapes the adapters pass through (``providers/openai.py``, ``providers/google.py``):
OpenAI Responses tools such as ``function`` and the remote ``mcp`` tool
(``server_url``, ``authorization``, ``headers``), and Google Interactions tools
such as ``function`` and ``mcp_server`` (``url``, ``headers``). The check is by
field name, so it covers tool types the broker does not know by name.

Only configuration objects are inspected. Schema fields (``parameters``,
``input_schema`` and the like, in any spelling such as Google's
``parametersJsonSchema``) describe the function's own arguments, where a property
called ``token`` or ``password`` is legitimate, so they are skipped.

A URL counts as carrying a credential when it has userinfo, a credential-named
query or fragment parameter (``token``, ``key``, ``sig``, ``X-Goog-Signature`` and
the like), or a path segment, query value or fragment value that looks like a secret
(``secret_like`` with ``opaque=True``). Each path segment, query value and fragment
value is percent-decoded first (``+`` stays ``+``), so a standard base64 secret sent
as ``%2F`` and ``%2B`` is checked as one run. URL-named fields are checked whatever
their value looks like; any other string, list elements included, is checked when
its whole value is an absolute URL. A ``data:`` URL (an image passed inline, for
example the image generation tool's ``input_image_mask.image_url``) is content, not
an address: no URL rule applies to it, only the known formats below.

A value looks like a secret when it holds a well-known credential format
(``_KNOWN_TOKEN``: ``sk-`` API keys of OpenAI and other vendors, Stripe, GitHub,
GitLab, Slack, AWS access key ids, Google API keys and OAuth tokens, Hugging Face,
npm, PyPI, Shopify, SendGrid, ``whsec_`` secrets; ``_JWT``: JWTs). That applies to every
configuration string under any field name, prose included: a tool ``description``
that quotes an example key such as ``AKIAIOSFODNN7EXAMPLE`` is refused, because an
example and a pasted live key have the same shape.

Inside a URL only, an opaque run also counts (``_opaque``): at least 32 characters
from the base64, base64url and hex alphabet (``A-Z a-z 0-9 - _ . ~ + / =``) after
hyphenated UUIDs are taken out, that holds a run of 32 or more hex digits with both
letters and digits, or that mixes letters and digits (or, without digits, both
cases) with a class change (lower, upper, digit) at 1 in 5 characters or more (1 in
2.2 without digits). Random keys change class at about 1 in 2 characters, slugs,
dates and version strings at 1 in 10 or less. A run with both cases is taken for a
CamelCase name instead when at least 70 percent of its letters and digits form words
(a capital or lowercase letter followed by two or more lowercase letters, with a
vowel); in random keys of 32 characters or more that share is about 50 percent or
less in 99 percent of samples. A whole path segment that is a lowercase SHA-1 or SHA-256
hex digest (40 or 64 hex digits, optionally ``sha1:``, ``sha256:`` or ``sha512:``
with 128) is taken for a commit or content hash and accepted; the same digits as a
query or fragment value are still refused.

Measured on seeded random samples, 4,000 per shape, each percent-encoded as a query
value: missed are 0.17 percent of standard base64 keys of 32 characters, 0.05 of 40,
0.03 of 44 and none of 64 (``+``, ``/`` and ``=`` included), 0.05 of 40-character
AWS-style secret keys, 0.03 of base64url and of base62 keys, 0.6 of lowercase and
0.9 of uppercase base36 keys, and no hex key; 0.17 percent of all 44,000. Missed
keys are nearly all keys without digits or base36 keys with few digit runs. As a
whole path segment, lowercase hex keys of exactly 40 or 64 digits are accepted as
digests as well (5.8 percent of hex keys of 32 to 64 digits). Wrongly refused, in
either place, are 0.07 to 0.25 percent of generated CamelCase names with digits
(software and dictionary words, with acronyms and versions), 0.23 to 0.25 percent of
kebab-case and snake_case slugs with digits and versions, 0.5 percent of slugs around
a CamelCase name, and no dotted names with versions and dates; 0.21 percent of all
32,000.

Limits: the check is by name and shape, a guard against accidental disclosure, not
a guarantee. Not detected: a credential shorter than 32 characters in a URL with no
known prefix, a lowercase hex credential of exactly 40 or 64 digits as a whole path
segment (it has the shape of a commit or content hash), a credential in a host name
label (unless it has a known prefix), an opaque credential outside a URL under an
unremarkable field name, and a credential split over several fields. Refused
although not a credential: a URL path segment, query value or fragment value of 32
or more random-looking characters, such as a 32-character hex id or MD5 (use the
hyphenated UUID form), an uppercase hex digest, a hex digest as a query value, an
IPFS CID, or a base64 value.

Declarations are also bounded in size and nesting (``check_tool_bounds``): they are
stored, resent on every turn and returned in job detail, and a declaration nested a
few hundred levels deep can be stored but never serialised again.
"""

from __future__ import annotations

import itertools
import json
import re
from collections.abc import Callable, Iterator
from typing import Any
from urllib.parse import SplitResult, unquote, urlsplit, urlunsplit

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
# Well-known credential formats, as a token not preceded by a letter or digit. Each has
# a minimum length, so a word such as "sk-learn" or "task-runner" does not match. JWTs
# are found apart (_JWT); _known_spans matches both as one alternation would.
_KNOWN_TOKEN = re.compile(
    r"(?<![A-Za-z0-9])(?:"
    r"sk-[A-Za-z0-9_-]{32,}"  # sk- API keys (OpenAI sk-, sk-proj-, sk-svcacct-, others)
    r"|[rs]k_(?:live|test)_[A-Za-z0-9]{16,}"  # Stripe secret and restricted keys
    r"|whsec_[A-Za-z0-9+/=]{16,}"  # Standard Webhooks secrets
    r"|gh[pousr]_[A-Za-z0-9]{30,}"  # GitHub tokens
    r"|github_pat_[A-Za-z0-9_]{30,}"
    r"|glpat-[A-Za-z0-9_-]{20,}"  # GitLab personal access tokens
    r"|xox[abposre]-[A-Za-z0-9-]{10,}"  # Slack tokens
    r"|xapp-[A-Za-z0-9-]{10,}"
    r"|(?:AKIA|ASIA)[A-Z0-9]{16}"  # AWS access key ids
    r"|AIza[A-Za-z0-9_-]{35}"  # Google API keys
    r"|ya29\.[A-Za-z0-9_-]{20,}"  # Google OAuth access tokens
    r"|hf_[A-Za-z0-9]{30,}"  # Hugging Face
    r"|npm_[A-Za-z0-9]{36}"
    r"|pypi-[A-Za-z0-9_-]{50,}"
    r"|shp(?:at|ss|ca|pa)_[a-fA-F0-9]{32}"  # Shopify
    r"|SG\.[A-Za-z0-9_-]{16,}\.[A-Za-z0-9_-]{16,}"  # SendGrid
    r")"
)
# JWTs (JWS compact) are matched apart: as one more alternative above, the check read from
# every "eyJ" after a "-" or "_" to the end of the run, quadratic in the run's length.
# _JWT starts only where a run of base64url characters starts and checks what follows
# the run once (a dot, a part of 10 or more, a dot), then looks in the run for an "eyJ"
# not preceded by a letter or digit, with 10 or more of the run after it (_JWT_START).
_JWT = re.compile(
    r"(?<![A-Za-z0-9_-])"
    r"(?=(?P<run>[A-Za-z0-9_-]*+)\.[A-Za-z0-9_-]{10,}+\.(?P<tail>[A-Za-z0-9_-]*+))"
    r"(?:[A-Za-z0-9_-]*?[_-])??eyJ[A-Za-z0-9_-]{10}"
)
_JWT_START = re.compile(r"(?<![A-Za-z0-9])eyJ")
# Opaque runs in a URL (see the module docstring for the rule and its measured miss rate).
OPAQUE_MIN_LENGTH = 32
# ``/`` is in the alphabet because standard base64 uses it; a literal ``/`` in a path
# separates segments before this applies, a decoded ``%2F`` does not.
_OPAQUE_RUN = re.compile(r"[A-Za-z0-9._~+/=-]{%d,}" % OPAQUE_MIN_LENGTH)  # noqa: UP031
_HEX_RUN = re.compile(r"[0-9a-fA-F]{%d,}" % OPAQUE_MIN_LENGTH)  # noqa: UP031
_UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.IGNORECASE)
# A whole path segment of this shape is a commit or content hash (git, OCI digests).
_DIGEST_SEGMENT = re.compile(
    r"(?:sha1:)?[0-9a-f]{40}|(?:sha256:)?[0-9a-f]{64}|sha512:[0-9a-f]{128}"
)
# Class changes (lower, upper, digit) per character from which a run counts as random,
# and the higher bar for a run without digits (mixed case only).
_OPAQUE_CHANGE_RATE = 0.2
_OPAQUE_CHANGE_RATE_NO_DIGITS = 0.45
# CamelCase: the share of a mixed-case run's letters and digits that form words, from
# which it is taken for a name. Tokens split at case and digit boundaries; a word is a
# capital or lowercase letter followed by two or more lowercase letters, with a vowel.
_CAMEL_TOKEN = re.compile(r"[A-Z]?[a-z]+|[A-Z]+(?![a-z])|[0-9]+")
_WORD = re.compile(r"[A-Z]?[a-z]{2,}")
_VOWELS = frozenset("aeiouyAEIOUY")
_CAMEL_WORD_SHARE = 0.7
REDACTED = "REDACTED"
_MAX_REPORTED = 5
# Nesting levels of one tool declaration, the tool object being level 1, and of
# vendor_options. A strict OpenAI function schema may nest 10 schema levels, about 25
# JSON levels with its wrapper, so 64 leaves room; a declaration without a limit
# could no longer be serialised from about 300 levels.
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


def _char_class(char: str) -> str:
    if char.isdigit():
        return "d"
    return "u" if char.isupper() else "l"


def _camel_case_name(run: str, letters_and_digits: int) -> bool:
    """True when most of ``run`` is words, as in ``GetOrderHistoryByRegionV2Endpoint``."""
    words = sum(
        len(token)
        for token in _CAMEL_TOKEN.findall(run)
        if _WORD.fullmatch(token) and not _VOWELS.isdisjoint(token)
    )
    return words >= _CAMEL_WORD_SHARE * letters_and_digits


def _opaque(text: str) -> bool:
    """True when ``text`` holds a long random-looking run (the rule is in the docstring)."""
    for match in _OPAQUE_RUN.finditer(_UUID.sub(" ", text)):
        run = match.group()
        for hex_run in _HEX_RUN.findall(run):
            if any(c.isdigit() for c in hex_run) and any(c.isalpha() for c in hex_run):
                return True
        # Separators count toward the length, not toward the class changes.
        classes = [_char_class(c) for c in run if c.isascii() and c.isalnum()]
        if len(classes) < 2:
            continue
        changes = sum(1 for a, b in itertools.pairwise(classes) if a != b)
        rate = changes / (len(classes) - 1)
        kinds = set(classes)
        if {"l", "u"} <= kinds and _camel_case_name(run, len(classes)):
            continue
        if "d" in kinds and kinds & {"l", "u"} and rate >= _OPAQUE_CHANGE_RATE:
            return True
        if "d" not in kinds and {"l", "u"} <= kinds and rate >= _OPAQUE_CHANGE_RATE_NO_DIGITS:
            return True
    return False


def _known_spans(text: str) -> Iterator[tuple[int, int]]:
    """``(start, end)`` of each well-known credential format in ``text``, JWTs included.

    The spans one alternation of all formats would match: leftmost first, not overlapping
    (no other format starts with ``eyJ``, so none starts where a JWT does). Each pattern
    searches on from where it stands, never again from the start, so the time is linear
    in the length of ``text``.
    """
    runs = _JWT.finditer(text)
    run = next(runs, None)

    def jwt_from(pos: int) -> tuple[int, int] | None:
        # The first JWT that starts at or after pos. Runs come in order, and a run without
        # a start at or after pos has none for a later pos either.
        nonlocal run
        while run is not None:
            start = _JWT_START.search(text, max(run.start(), pos), run.end("run") - 10)
            if start:
                return start.start(), run.end("tail")
            run = next(runs, None)
        return None

    other = _KNOWN_TOKEN.search(text)
    jwt = jwt_from(0)
    while True:
        if other and (jwt is None or other.start() < jwt[0]):
            span = other.span()
        elif jwt:
            span = jwt
        else:
            return
        yield span
        # A match that starts inside the span just taken is not one any more.
        if other and other.start() < span[1]:
            other = _KNOWN_TOKEN.search(text, span[1])
        if jwt and jwt[0] < span[1]:
            jwt = jwt_from(span[1])


def _redact_known(text: str) -> str:
    """``text`` with each well-known credential format replaced by REDACTED."""
    pieces: list[str] = []
    end = 0
    for start, stop in _known_spans(text):
        pieces += (text[end:start], REDACTED)
        end = stop
    return "".join(pieces) + text[end:]


def secret_like(text: str, *, opaque: bool = False) -> bool:
    """True for text holding a well-known credential format or a JWT.

    With ``opaque`` (URL path segments, query and fragment values) a long
    random-looking run counts as well. ``REDACTED`` never counts.
    """
    if not text or text == REDACTED:
        return False
    return (
        _KNOWN_TOKEN.search(text) is not None
        or _JWT.search(text) is not None
        or (opaque and _opaque(text))
    )


def _data_url(value: str) -> bool:
    return value.lstrip()[:5].lower() == "data:"


def _params(text: str) -> list[tuple[str, str, str]]:
    """``(raw piece, name, value)`` of each ``&``-separated query or fragment part.

    Name and value are percent-decoded with ``unquote`` rather than form decoding, so
    the ``+`` of a base64 value stays part of the run instead of becoming a space.
    """
    pairs = []
    for piece in text.split("&"):
        if piece:
            name, _, value = piece.partition("=")
            pairs.append((piece, unquote(name), unquote(value)))
    return pairs


def _secret_segment(segment: str) -> bool:
    """A secret-like path segment (raw, as split on ``/``), percent-decoded first."""
    decoded = unquote(segment)
    if _DIGEST_SEGMENT.fullmatch(decoded):
        # A commit or content hash. All hex digits, so no known format either.
        return False
    return secret_like(decoded, opaque=True)


# urlsplit keeps its last 128 results (functools.lru_cache), so each checked URL, up to
# 256 KiB, would stay alive after its request. The undecorated function parses the same
# way; should a later Python drop the cache, urlsplit itself is used.
_urlsplit: Callable[[str], SplitResult] = getattr(urlsplit, "__wrapped__", urlsplit)


def _url_has_credentials(value: str) -> bool:
    """True for a URL with userinfo, a credential-named parameter or a secret-like part.

    Secret-like parts are path segments, query and fragment names and values, each
    percent-decoded, with the opaque rule. A URL that does not parse counts as carrying
    one when it has an ``@`` or a ``?`` or anything secret-like, so a malformed value
    cannot slip past.
    """
    try:
        parts = _urlsplit(value.strip())
    except ValueError:
        return "@" in value or "?" in value or secret_like(unquote(value), opaque=True)
    params = _params(parts.query) + _params(parts.fragment)
    # An empty or already redacted value carries nothing.
    return (
        "@" in parts.netloc
        or any(_credential_param(k) and v not in ("", REDACTED) for _, k, v in params)
        or any(secret_like(k, opaque=True) or secret_like(v, opaque=True) for _, k, v in params)
        or any(_secret_segment(seg) for seg in parts.path.split("/"))
    )


def _segment(key: str) -> str:
    if re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", key):
        return f".{key}"
    # Odd names are quoted and cut, so the error never carries a long caller string.
    return "[" + repr(key[:64]) + "]"


Container = dict[str, Any] | list[Any]
# Where a field sits: ``(parent, step)``, the step being the key of a dict entry (as
# ``str``) or the index of a list element, and ``(None, i)`` standing for ``tools[i]``.
# A field's path shares its parent's link, so the walk never writes out the keys above
# a field; ``_path_text`` builds the text only for a path that is shown.
type _Path = tuple[_Path | None, str | int]


def _path_text(path: _Path) -> str:
    """The text of ``path``, such as ``tools[0].config['API-Key'][2]``. Iterative."""
    steps: list[str | int] = []
    link: _Path | None = path
    while link is not None:
        link, step = link
        steps.append(step)
    # The outermost step is the index of the tool.
    tool = steps.pop()
    return f"tools[{tool}]" + "".join(
        [_segment(step) if isinstance(step, str) else f"[{step}]" for step in reversed(steps)]
    )


def _tools_entered(tools: list[Any]) -> Iterator[tuple[_Path, Container]]:
    """The tools the walk enters, in order, each with its path: those with fields."""
    for i, tool in enumerate(tools):
        if isinstance(tool, dict | list):
            yield (None, i), tool


def _children_entered(path: _Path, node: Container) -> Iterator[tuple[_Path, Container]]:
    """The children of ``node`` the walk enters, in order, each with its path.

    Only dicts and lists have fields to yield, so a scalar is not entered. Values under
    schema keys are not entered either, and a credential field is refused or dropped
    whole, so it is not entered.
    """
    if isinstance(node, dict):
        for key, value in node.items():
            if isinstance(value, dict | list):
                name = str(key)
                if not _schema_key(name) and not _credential_field(name, node):
                    yield (path, name), value
    else:
        for j, value in enumerate(node):
            if isinstance(value, dict | list):
                yield (path, j), value


def _walk(tools: list[Any]) -> Iterator[tuple[_Path, str, Container, str | int, Any]]:
    """Yield ``(path, name, container, slot, value)`` for every configuration field.

    ``path`` is a ``_Path`` link, written out by ``_path_text`` only for the fields a
    refusal names. ``name`` is the key of a dict entry (as ``str``) and empty for a list
    element; ``slot`` is the key or index as it stands in ``container``. Values under
    schema keys and credential fields are yielded (their key name counts) but not
    entered. The fields of a container come in order, then the subtree of each child it
    enters in full before the next.

    Iterative, so a deeply nested declaration cannot exhaust the stack, and the extra
    memory grows with the depth, not with the number of fields: one iterator per open
    container, over the children still to enter. Each container is read twice, for its
    fields and then for the children to enter, so the tree must not change during the
    walk; callers apply their edits after it.
    """
    stack: list[Iterator[tuple[_Path, Container]]] = [_tools_entered(tools)]
    while stack:
        entry = next(stack[-1], None)
        if entry is None:
            stack.pop()
            continue
        path, node = entry
        if isinstance(node, dict):
            for key, value in node.items():
                name = str(key)
                yield (path, name), name, node, key, value
        else:
            for j, value in enumerate(node):
                yield (path, j), "", node, j, value
        stack.append(_children_entered(path, node))


def _empty(value: Any) -> bool:
    # An empty or null field carries nothing, so it is not refused (it is still dropped
    # from job detail).
    return value is None or (isinstance(value, str | dict | list) and not value)


def _bearer_value(value: Any) -> bool:
    return isinstance(value, str) and _BEARER_VALUE.fullmatch(value.strip()) is not None


def _token_value(value: Any) -> bool:
    """A string under any field name that holds a well-known credential format."""
    return isinstance(value, str) and secret_like(value)


def _url_value(name: str, value: Any) -> bool:
    """A string that is (or, under a URL-named key, is meant as) a URL with a credential.

    Under a URL-named key every value is checked, so a malformed one cannot slip past.
    Any other string, a list element included, is checked when the whole value is an
    absolute URL, so prose that merely mentions a URL is not refused. A ``data:`` URL
    is inline content, so no URL rule applies to it.
    """
    if not isinstance(value, str) or _data_url(value):
        return False
    if not (name and _url_key(name)) and _ABSOLUTE_URL.fullmatch(value.strip()) is None:
        return False
    return _url_has_credentials(value)


def _findings(tools: list[Any]) -> Iterator[_Path]:
    """The path of each field that carries a credential, in walk order, not written out."""
    for path, name, container, _, value in _walk(tools):
        if (
            (_credential_field(name, container) and not _empty(value))
            or _url_value(name, value)
            or _bearer_value(value)
            or _token_value(value)
        ):
            yield path


def credential_paths(tools: list[Any] | None) -> list[str]:
    """Paths such as ``tools[0].authorization`` of fields that carry a credential."""
    return [_path_text(path) for path in _findings(tools or [])]


def _containers(node: Container) -> Iterator[Container]:
    """The dicts and lists directly inside ``node``, in order."""
    for value in node.values() if isinstance(node, dict) else node:
        if isinstance(value, dict | list):
            yield value


def nesting_depth(value: Any) -> int:
    """Levels of dicts and lists in ``value``; a scalar is 0. Iterative, no recursion.

    Stops at TOOLS_MAX_DEPTH + 1: a deeper value reports that, not its full depth. The
    extra memory grows with the depth only: one iterator per open container, over the
    containers in it, so a scalar costs no memory.
    """
    if not isinstance(value, dict | list):
        return 0
    deepest = 0
    # The open containers, outermost first: their number is the depth of the last one.
    stack: list[Iterator[Container]] = [_containers(value)]
    while stack:
        if len(stack) > TOOLS_MAX_DEPTH:
            # Deep enough to refuse; walking further only costs time.
            return len(stack)
        deepest = max(deepest, len(stack))
        child = next(stack[-1], None)
        if child is None:
            stack.pop()
        else:
            stack.append(_containers(child))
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
    """A rejection message naming the offending paths, or None. Never quotes a value.

    It names the first _MAX_REPORTED paths and counts the others, so only the paths it
    names are written out.
    """
    findings = _findings(tools or [])
    named = [_path_text(path) for path in itertools.islice(findings, _MAX_REPORTED)]
    if not named:
        return None
    others = sum(1 for _ in findings)
    shown = ", ".join(named)
    more = f" and {others} more" if others else ""
    return (
        f"tool declarations must not carry credentials: {shown}{more}. Remove "
        "authorization values, headers, keys and tokens, and credentials in URLs"
    )


def _redact_url(value: str) -> str:
    try:
        parts = _urlsplit(value.strip())
    except ValueError:
        return REDACTED

    def scrub(text: str) -> str:
        # Only an offending name or value is replaced; every other part keeps its
        # original spelling.
        pieces = []
        for piece, name, param in _params(text):
            if "=" not in piece:
                pieces.append(REDACTED if secret_like(name, opaque=True) else piece)
                continue
            raw_name, _, raw_value = piece.partition("=")
            if secret_like(name, opaque=True):
                raw_name = REDACTED
            if (
                (_credential_param(name) and param not in ("", REDACTED))
                or secret_like(param, opaque=True)
                or secret_like(name)
            ):
                raw_value = REDACTED
            pieces.append(f"{raw_name}={raw_value}")
        return "&".join(pieces)

    netloc = parts.netloc.rsplit("@", 1)[-1]
    path = "/".join(REDACTED if _secret_segment(seg) else seg for seg in parts.path.split("/"))
    url = urlunsplit((parts.scheme, netloc, path, scrub(parts.query), scrub(parts.fragment)))
    # A known format elsewhere (a host name label, for example) is cut out as well.
    return _redact_known(url)


def _copy(value: Any) -> Any:
    """A deep copy of JSON-shaped data, iterative so any stored depth can be copied.

    copy.deepcopy recurses about three frames per level and fails from about 330
    levels; job detail copies what is stored, whatever depth it has.
    """
    if not isinstance(value, dict | list):
        return value
    root: dict[str, Any] | list[Any] = {} if isinstance(value, dict) else []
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


def redact_tool_credentials(tools: list[Any] | None) -> list[Any] | None:
    """A copy of ``tools`` without credential fields; the input is not changed.

    Credential-named fields are removed, credentials in URL fields (userinfo,
    parameters, secret-like path segments), ``Bearer ...`` values and well-known
    credential formats in other strings are replaced by ``REDACTED``. Schema fields
    stay as they are. The full rule set applies, as at submit. Iterative throughout,
    so a declaration of any depth is handled.
    """
    if tools is None:
        return None
    result: list[Any] = _copy(tools)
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
        elif _token_value(value):
            replacements.append((container, slot, _redact_known(value)))
    for container, slot, new in replacements:
        container[slot] = new  # type: ignore[index]
    for parent, key in removals:
        parent.pop(key, None)
    return result


def tools_for_view(tools: list[Any] | None) -> list[Any] | None:
    """Tool declarations as job detail shows them: redacted, and bounded in depth.

    Submit refuses what these rules find (``check_tools``) and declarations deeper
    than TOOLS_MAX_DEPTH (``check_tool_bounds``), so for a stored row they change
    nothing; they apply again to what is shown so that job detail never returns a
    credential or fails, whatever a row holds. The full rule set applies, opaque URL
    parts included, to what is shown only: the stored declaration is not changed. A
    declaration nested deeper than TOOLS_MAX_DEPTH, which the response serialiser
    cannot write from about 250 levels, is shown as a placeholder naming the limit.
    """
    shown = redact_tool_credentials(tools)
    if shown is None:
        return None
    for i, tool in enumerate(shown):
        if nesting_depth(tool) > TOOLS_MAX_DEPTH:
            kind = tool.get("type") if isinstance(tool, dict) else None
            shown[i] = {
                "type": kind if isinstance(kind, str) else None,
                "omitted": (
                    f"this declaration nests more than {TOOLS_MAX_DEPTH} levels deep; it is "
                    "stored and sent unchanged but not shown"
                ),
            }
    return shown
