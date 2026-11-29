"""Strict parsing of the built-in price table and the operator price file.

The operator file (``BROKER_PRICE_FILE``) adds or overrides model prices, adds
models to tiers that have a fixed model list, and limits the models each
provider accepts. Every rule here runs at startup, so a bad file stops the
broker instead of producing wrong costs later. Error messages name the place
and the problem; they never repeat a price value.
"""

from __future__ import annotations

import itertools
import json
import math
import os
import re
import stat
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from importlib import resources
from pathlib import Path
from typing import Any, Literal

from deferred_broker.pricing import TOKEN_CLASSES, ModelPrice, TierPrice
from deferred_broker.tiers import tier_model_lists

ENV_NAME = "BROKER_PRICE_FILE"
BUILTIN_NAME = "prices.json"
MAX_FILE_BYTES = 1024 * 1024
PROVIDERS = ("openai", "google", "fake")
MAX_PRICE = Decimal(100_000)
MAX_VERSION_CHARS = 64
MAX_SOURCE_CHARS = 500
# Longer integer literals are refused before int() sees them (Python itself stops at
# 4300 digits with a bare ValueError). No field needs more than a handful of digits.
MAX_INT_DIGITS = 100

_MODEL_ID = re.compile(r"[A-Za-z0-9._:/@-]{1,128}")
_PLAIN_KEY = re.compile(r"[A-Za-z0-9._:/@-]{1,64}")
_DECIMAL = re.compile(r"[0-9]{1,12}(\.[0-9]{1,12})?")
_NEGATIVE = re.compile(r"-[0-9]+(\.[0-9]+)?")
_DAY = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
# C0 and C1 control characters and DEL.
_CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f]")

_REQUIRED_PRICES = ("input_usd_per_mtok", "cached_input_usd_per_mtok", "output_usd_per_mtok")
_OPTIONAL_PRICES = ("cache_write_30m_usd_per_mtok", "cache_write_12h_usd_per_mtok")
_LONG_PRICES = (
    "long_context_input_usd_per_mtok",
    "long_context_cached_input_usd_per_mtok",
    "long_context_output_usd_per_mtok",
    "long_context_cache_write_30m_usd_per_mtok",
    "long_context_cache_write_12h_usd_per_mtok",
)
_ENTRY_REQUIRED = (
    "provider",
    "model",
    *_REQUIRED_PRICES,
    "effective_from",
    "effective_until",
    "source_url",
    "checked_on",
)
_ENTRY_KEYS = frozenset(
    {*_ENTRY_REQUIRED, *_OPTIONAL_PRICES, *_LONG_PRICES, "long_context_threshold"}
)
_TIER_KEYS = ("provider", "tier", "discount", "applies_to", "source_url", "checked_on")
_OPERATOR_KEYS = ("version", "models", "tier_models", "allowed_models")
_BUILTIN_REQUIRED = ("version", "models", "tiers")
_BUILTIN_OPTIONAL = ("currency", "unit", "note")

Origin = Literal["repository", "operator"]


class PriceFileError(ValueError):
    """A price table that the broker refuses. The text names source, place and problem."""

    def __init__(self, source: str, path: str, problem: str) -> None:
        self.source = source
        self.path = path
        self.problem = problem
        where = f"{path}: " if path else ""
        super().__init__(f"{source}: {where}{problem}")


@dataclass(frozen=True)
class Entry:
    """A validated model price with the place it came from, for error messages."""

    source: str
    path: str
    price: ModelPrice


@dataclass(frozen=True)
class BuiltinPrices:
    version: str
    models: tuple[Entry, ...]
    tiers: Mapping[tuple[str, str], TierPrice]


@dataclass(frozen=True)
class OperatorPrices:
    version: str
    models: tuple[Entry, ...]
    tier_models: Mapping[str, frozenset[str]]  # tier key such as "openai/2h" to added models
    allowed_models: Mapping[str, frozenset[str]]  # provider to the only models it accepts


# JSON decoding


class _DuplicateKey(Exception):
    def __init__(self, key: str) -> None:
        self.key = key


class _BadConstant(Exception):
    pass


class _BadInt(Exception):
    pass


def _pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in pairs:
        if key in out:
            raise _DuplicateKey(key)
        out[key] = value
    return out


def _reject_constant(_name: str) -> Any:
    raise _BadConstant


def _bounded_int(text: str) -> int:
    if len(text.lstrip("-")) > MAX_INT_DIGITS:
        raise _BadInt
    return int(text)


def show(key: str) -> str:
    """A key or id as it may appear in a message: quoted, escaped and cut short."""
    if _PLAIN_KEY.fullmatch(key):
        return f'"{key}"'
    cut = key[:64]
    return json.dumps(cut) + ("..." if len(key) > len(cut) else "")


def decode(text: str, source: str) -> Any:
    """JSON with duplicate object keys, NaN, Infinity and huge integers refused.

    Every failure is a PriceFileError naming the source; none repeats a value.
    """
    try:
        return json.loads(
            text,
            object_pairs_hook=_pairs,
            parse_constant=_reject_constant,
            parse_int=_bounded_int,
        )
    except _DuplicateKey as exc:
        raise PriceFileError(
            source, "", f"duplicate key {show(exc.key)} in a JSON object"
        ) from None
    except _BadConstant:
        raise PriceFileError(source, "", "NaN and Infinity are not allowed") from None
    except json.JSONDecodeError as exc:
        # The decoder message names the expected token, never the file content.
        raise PriceFileError(
            source, "", f"not valid JSON: {exc.msg} at line {exc.lineno} column {exc.colno}"
        ) from None
    except _BadInt:
        raise PriceFileError(
            source, "", f"an integer has more than {MAX_INT_DIGITS} digits"
        ) from None
    except RecursionError:
        raise PriceFileError(source, "", "JSON is nested too deeply") from None
    except ValueError:
        # Any other decoder refusal; its text could quote the input, so it is not shown.
        raise PriceFileError(source, "", "not valid JSON") from None


# Field checks. Each returns the parsed value or raises PriceFileError.


def _object(value: Any, source: str, path: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise PriceFileError(source, path, "must be a JSON object")
    return value


def _list(value: Any, source: str, path: str) -> list[Any]:
    if not isinstance(value, list):
        raise PriceFileError(source, path, "must be a JSON list")
    return value


def _text(value: Any, source: str, path: str, limit: int, what: str) -> str:
    if not isinstance(value, str) or not value.strip() or len(value) > limit:
        raise PriceFileError(
            source, path, f"must be {what}: a non-empty string up to {limit} chars"
        )
    if _CONTROL.search(value):
        raise PriceFileError(source, path, "must not contain control characters")
    return value


def _version(value: Any, source: str, path: str) -> str:
    return _text(value, source, path, MAX_VERSION_CHARS, "a version label")


def _provider(value: Any, source: str, path: str) -> str:
    if value not in PROVIDERS:
        raise PriceFileError(source, path, f"must be one of {', '.join(PROVIDERS)}")
    assert isinstance(value, str)
    return value


def _model_id(value: Any, source: str, path: str) -> str:
    if not isinstance(value, str) or not _MODEL_ID.fullmatch(value):
        raise PriceFileError(
            source, path, "must be a model id of 1 to 128 characters from A-Z a-z 0-9 . _ : / @ -"
        )
    return value


def _price(value: Any, source: str, path: str) -> Decimal:
    # JSON numbers are refused: a float such as 0.1 is not the decimal the vendor lists.
    if isinstance(value, str) and _NEGATIVE.fullmatch(value):
        raise PriceFileError(source, path, "must be 0 or more")
    if not isinstance(value, str) or not _DECIMAL.fullmatch(value):
        raise PriceFileError(source, path, 'must be a decimal string such as "2.50"')
    amount = Decimal(value)
    if amount >= MAX_PRICE:
        raise PriceFileError(source, path, f"must be below {MAX_PRICE}")
    return amount


def _optional_price(raw: Mapping[str, Any], key: str, source: str, where: str) -> Decimal | None:
    value = raw.get(key)
    return None if value is None else _price(value, source, f"{where}.{key}")


def _instant(value: Any, source: str, path: str) -> float | None:
    if value is None:
        return None
    example = 'such as "2026-12-01T00:00:00Z"'
    if not isinstance(value, str) or len(value) > 64:
        raise PriceFileError(source, path, f"must be null or an ISO 8601 instant {example}")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise PriceFileError(
            source, path, f"must be null or an ISO 8601 instant {example}"
        ) from None
    # Unverified: the timezone of vendor price changes; prices.json applies them at 00:00 UTC.
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        # A naive time would be read in the server's local zone by .timestamp().
        raise PriceFileError(source, path, f"needs a UTC offset or Z, {example}")
    return parsed.timestamp()


def _day(value: Any, source: str, path: str) -> str:
    if isinstance(value, str) and _DAY.fullmatch(value):
        try:
            date.fromisoformat(value)
        except ValueError:
            pass
        else:
            return value
    raise PriceFileError(source, path, "must be a date YYYY-MM-DD")


def _known_keys(
    raw: Mapping[str, Any], allowed: Sequence[str] | frozenset[str], source: str, path: str
) -> None:
    unknown = sorted(k for k in raw if k not in allowed)
    if unknown:
        names = ", ".join(sorted(allowed))
        raise PriceFileError(source, path, f"unknown key {show(unknown[0])}; allowed: {names}")


def _required_keys(raw: Mapping[str, Any], required: Sequence[str], source: str, path: str) -> None:
    for key in required:
        if key not in raw:
            prefix = f"{path}." if path else ""
            raise PriceFileError(source, f"{prefix}{key}", "is required")


def model_entry(raw: Any, source: str, where: str, origin: Origin) -> Entry:
    """One ``models`` entry, the same rules for the built-in table and the operator file."""
    obj = _object(raw, source, where)
    _known_keys(obj, _ENTRY_KEYS, source, where)
    _required_keys(obj, _ENTRY_REQUIRED, source, where)
    provider = _provider(obj["provider"], source, f"{where}.provider")
    model = _model_id(obj["model"], source, f"{where}.model")
    threshold = obj.get("long_context_threshold")
    if threshold is not None and (
        isinstance(threshold, bool) or not isinstance(threshold, int) or threshold <= 0
    ):
        raise PriceFileError(
            source, f"{where}.long_context_threshold", "must be null or a positive integer"
        )
    # A missing or null long-context price falls back to the base rate; "0" is a price.
    long_prices = [_optional_price(obj, key, source, where) for key in _LONG_PRICES]
    if threshold is None and any(p is not None for p in long_prices):
        raise PriceFileError(
            source,
            f"{where}.long_context_threshold",
            "is required when a long-context price is set",
        )
    start = _instant(obj["effective_from"], source, f"{where}.effective_from")
    until = _instant(obj["effective_until"], source, f"{where}.effective_until")
    if start is not None and until is not None and not start < until:
        raise PriceFileError(source, f"{where}.effective_from", "must be before effective_until")
    price = ModelPrice(
        provider=provider,
        model=model,
        input=_price(obj["input_usd_per_mtok"], source, f"{where}.input_usd_per_mtok"),
        cached_input=_price(
            obj["cached_input_usd_per_mtok"], source, f"{where}.cached_input_usd_per_mtok"
        ),
        cache_write_30m=_optional_price(obj, "cache_write_30m_usd_per_mtok", source, where),
        cache_write_12h=_optional_price(obj, "cache_write_12h_usd_per_mtok", source, where),
        output=_price(obj["output_usd_per_mtok"], source, f"{where}.output_usd_per_mtok"),
        long_context_threshold=threshold,
        long_context_input=long_prices[0],
        long_context_cached_input=long_prices[1],
        long_context_output=long_prices[2],
        long_context_cache_write_30m=long_prices[3],
        long_context_cache_write_12h=long_prices[4],
        effective_from=start,
        effective_until=until,
        source_url=_text(
            obj["source_url"],
            source,
            f"{where}.source_url",
            MAX_SOURCE_CHARS,
            "a source (a URL or a contract reference)",
        ),
        checked_on=_day(obj["checked_on"], source, f"{where}.checked_on"),
        origin=origin,
    )
    return Entry(source, where, price)


def _model_entries(raw: Any, source: str, origin: Origin) -> tuple[Entry, ...]:
    items = _list(raw, source, "models")
    return tuple(model_entry(item, source, f"models[{i}]", origin) for i, item in enumerate(items))


def check_periods(entries: Sequence[Entry]) -> None:
    """Periods of one (provider, model) may not overlap: from inclusive, until exclusive."""
    groups: dict[tuple[str, str], list[Entry]] = {}
    for entry in entries:
        groups.setdefault((entry.price.provider, entry.price.model), []).append(entry)
    for (provider, model), group in groups.items():
        ordered = sorted(
            group,
            key=lambda e: -math.inf if e.price.effective_from is None else e.price.effective_from,
        )
        for before, after in itertools.pairwise(ordered):
            until = before.price.effective_until
            start = after.price.effective_from
            if until is None or start is None or start < until:
                other = (
                    before.path
                    if before.source == after.source
                    else (f"{before.source} {before.path}")
                )
                raise PriceFileError(
                    after.source,
                    after.path,
                    f"the period for {provider} {show(model)} overlaps {other} "
                    "(effective_from is inclusive, effective_until exclusive, null is open-ended)",
                )


# The built-in table


def _tier_row(raw: Any, source: str, where: str) -> TierPrice:
    obj = _object(raw, source, where)
    _known_keys(obj, _TIER_KEYS, source, where)
    _required_keys(obj, _TIER_KEYS, source, where)
    discount = _price(obj["discount"], source, f"{where}.discount")
    if discount >= 1:
        raise PriceFileError(source, f"{where}.discount", "must be below 1")
    applies_to = _list(obj["applies_to"], source, f"{where}.applies_to")
    for i, token_class in enumerate(applies_to):
        if token_class not in TOKEN_CLASSES:
            raise PriceFileError(
                source, f"{where}.applies_to[{i}]", f"must be one of {', '.join(TOKEN_CLASSES)}"
            )
    return TierPrice(
        provider=_provider(obj["provider"], source, f"{where}.provider"),
        tier=_text(obj["tier"], source, f"{where}.tier", 32, "a tier name"),
        discount=discount,
        applies_to=frozenset(applies_to),
        source_url=_text(
            obj["source_url"], source, f"{where}.source_url", MAX_SOURCE_CHARS, "a source URL"
        ),
        checked_on=_day(obj["checked_on"], source, f"{where}.checked_on"),
    )


def parse_builtin(data: Any, source: str = BUILTIN_NAME) -> BuiltinPrices:
    """The repository table. Same entry rules as the operator file, so a bad edit fails."""
    obj = _object(data, source, "")
    _known_keys(obj, (*_BUILTIN_REQUIRED, *_BUILTIN_OPTIONAL), source, "")
    _required_keys(obj, _BUILTIN_REQUIRED, source, "")
    if obj.get("currency", "USD") != "USD":
        raise PriceFileError(source, "currency", 'must be "USD"')
    if obj.get("unit", "per 1M tokens") != "per 1M tokens":
        raise PriceFileError(source, "unit", 'must be "per 1M tokens"')
    version = _version(obj["version"], source, "version")
    models = _model_entries(obj["models"], source, "repository")
    check_periods(models)
    tiers: dict[tuple[str, str], TierPrice] = {}
    for i, row in enumerate(_list(obj["tiers"], source, "tiers")):
        tier = _tier_row(row, source, f"tiers[{i}]")
        if (tier.provider, tier.tier) in tiers:
            raise PriceFileError(source, f"tiers[{i}]", "names a tier that is listed before")
        tiers[(tier.provider, tier.tier)] = tier
    return BuiltinPrices(version, models, tiers)


def builtin_data() -> Any:
    text = resources.files("deferred_broker").joinpath(BUILTIN_NAME).read_text("utf-8")
    return decode(text, BUILTIN_NAME)


# The operator file


def _model_list(raw: Any, source: str, path: str, empty_hint: str) -> frozenset[str]:
    items = _list(raw, source, path)
    if not items:
        raise PriceFileError(source, path, f"must list at least one model; {empty_hint}")
    seen: set[str] = set()
    for i, item in enumerate(items):
        model = _model_id(item, source, f"{path}[{i}]")
        if model in seen:
            raise PriceFileError(source, f"{path}[{i}]", f"lists {show(model)} twice")
        seen.add(model)
    return frozenset(seen)


def _tier_models(
    raw: Any, source: str, tier_lists: Mapping[str, frozenset[str] | None]
) -> dict[str, frozenset[str]]:
    obj = _object(raw, source, "tier_models")
    fixed = sorted(key for key, models in tier_lists.items() if models is not None)
    out: dict[str, frozenset[str]] = {}
    for key, models in obj.items():
        path = f"tier_models[{show(key)}]"
        if key not in tier_lists:
            raise PriceFileError(
                source, path, f"is not a known tier; tiers with a model list: {', '.join(fixed)}"
            )
        if tier_lists[key] is None:
            raise PriceFileError(
                source,
                path,
                "accepts any model of its provider already; only tiers with a model list "
                f"take additions: {', '.join(fixed)}",
            )
        out[key] = _model_list(models, source, path, "leave the tier out instead")
    return out


def _allowed_models(raw: Any, source: str) -> dict[str, frozenset[str]]:
    obj = _object(raw, source, "allowed_models")
    out: dict[str, frozenset[str]] = {}
    for provider, models in obj.items():
        path = f"allowed_models[{show(provider)}]"
        _provider(provider, source, path)
        out[provider] = _model_list(
            models, source, path, "to refuse every model, disable the provider instead"
        )
    return out


def parse_operator(
    data: Any,
    source: str = ENV_NAME,
    tier_lists: Mapping[str, frozenset[str] | None] | None = None,
) -> OperatorPrices:
    """The operator file, already decoded. ``tier_lists`` defaults to the tier catalogue."""
    lists = tier_model_lists() if tier_lists is None else tier_lists
    obj = _object(data, source, "")
    if "tiers" in obj:
        raise PriceFileError(
            source,
            "tiers",
            "tier discounts cannot be set here; they follow the vendor and come from the "
            "repository table (prices.json)",
        )
    _known_keys(obj, _OPERATOR_KEYS, source, "")
    _required_keys(obj, ("version",), source, "")
    version = _version(obj["version"], source, "version")
    models = _model_entries(obj.get("models", []), source, "operator")
    check_periods(models)
    tier_models = _tier_models(obj.get("tier_models", {}), source, lists)
    allowed = _allowed_models(obj.get("allowed_models", {}), source)
    return OperatorPrices(version, models, tier_models, allowed)


def read_operator(path: str | os.PathLike[str]) -> OperatorPrices:
    """Read and validate the operator file. The only I/O in this module besides prices.json."""
    file = Path(path)
    shown = str(path)
    try:
        info = file.stat()
        if not stat.S_ISREG(info.st_mode):
            raise PriceFileError(ENV_NAME, "", f"not a regular file: {shown}")
        if info.st_size > MAX_FILE_BYTES:
            raise PriceFileError(ENV_NAME, "", f"file is larger than 1 MiB: {shown}")
        with file.open("rb") as handle:
            raw = handle.read(MAX_FILE_BYTES + 1)
    except FileNotFoundError:
        raise PriceFileError(ENV_NAME, "", f"file not found: {shown}") from None
    except PriceFileError:
        raise
    except OSError as exc:
        raise PriceFileError(ENV_NAME, "", f"cannot read {shown}: {exc.strerror}") from None
    # Checked again after reading: the file may have grown since the stat.
    if len(raw) > MAX_FILE_BYTES:
        raise PriceFileError(ENV_NAME, "", f"file is larger than 1 MiB: {shown}")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise PriceFileError(ENV_NAME, "", "file is not UTF-8") from None
    return parse_operator(decode(text, ENV_NAME))


# Merging


def _span(price: ModelPrice) -> tuple[float, float]:
    start = -math.inf if price.effective_from is None else price.effective_from
    until = math.inf if price.effective_until is None else price.effective_until
    return start, until


def _union(spans: Sequence[tuple[float, float]]) -> list[tuple[float, float]]:
    """Half-open spans joined where they overlap or touch, in order."""
    out: list[tuple[float, float]] = []
    for start, until in sorted(spans):
        if out and start <= out[-1][1]:
            out[-1] = (out[-1][0], max(out[-1][1], until))
        else:
            out.append((start, until))
    return out


def _uncovered(
    need: Sequence[tuple[float, float]], have: Sequence[tuple[float, float]]
) -> list[tuple[float, float]]:
    """The parts of ``need`` that ``have`` does not cover."""
    gaps: list[tuple[float, float]] = []
    covered = _union(have)
    for start, until in _union(need):
        cursor = start
        for c_start, c_until in covered:
            if c_until <= cursor:
                continue
            if c_start >= until:
                break
            if c_start > cursor:
                gaps.append((cursor, c_start))
            cursor = c_until
            if cursor >= until:
                break
        if cursor < until:
            gaps.append((cursor, until))
    return gaps


def _bound(instant: float, open_end: str) -> str:
    if math.isinf(instant):
        return open_end
    return datetime.fromtimestamp(instant, UTC).isoformat().replace("+00:00", "Z")


def check_coverage(builtin: Sequence[Entry], operator: Sequence[Entry]) -> None:
    """Operator entries for a model must cover every instant its built-in entries cover.

    They replace the built-in entries as a whole, so a gap would leave turns in it
    unpriced, and the ledger keeps a turn as it was priced when it finished.
    """
    groups: dict[tuple[str, str], list[Entry]] = {}
    for entry in operator:
        groups.setdefault((entry.price.provider, entry.price.model), []).append(entry)
    for (provider, model), entries in groups.items():
        need = [
            _span(e.price)
            for e in builtin
            if (e.price.provider, e.price.model) == (provider, model)
        ]
        gaps = _uncovered(need, [_span(e.price) for e in entries])
        if not gaps:
            continue
        shown = ", ".join(
            f"{_bound(start, 'the open start')} to {_bound(until, 'the open end')}"
            for start, until in gaps
        )
        restate = "that period" if len(gaps) == 1 else "those periods"
        raise PriceFileError(
            entries[0].source,
            "models",
            f"{provider}/{model}: the operator entries replace the built-in prices but do "
            f"not cover {shown}; restate {restate}",
        )


def merge(builtin: BuiltinPrices, operator: OperatorPrices | None) -> list[ModelPrice]:
    """Operator entries for a (provider, model) replace every built-in entry for it.

    The operator entries must cover every instant the built-in entries covered
    (``check_coverage``); they may extend it, and they may add new models.
    """
    if operator is None:
        return [e.price for e in builtin.models]
    check_coverage(builtin.models, operator.models)
    replaced = {(e.price.provider, e.price.model) for e in operator.models}
    kept = [e for e in builtin.models if (e.price.provider, e.price.model) not in replaced]
    merged = [*kept, *operator.models]
    # Each (provider, model) now comes from one source only, so this repeats the
    # per-source checks; it stays as the guard for the merged table itself.
    check_periods(merged)
    return [e.price for e in merged]
