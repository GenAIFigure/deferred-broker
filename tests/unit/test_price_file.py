import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest

from deferred_broker import price_file
from deferred_broker.price_file import (
    MAX_FILE_BYTES,
    Entry,
    PriceFileError,
    check_periods,
    parse_builtin,
    parse_operator,
    read_operator,
)
from deferred_broker.pricing import PriceTable
from deferred_broker.providers.base import Usage
from deferred_broker.tiers import NoTierFits, catalogue, choose, estimate_tokens

EXAMPLE = Path(__file__).resolve().parents[2] / "examples" / "prices.operator.example.json"
M = 1_000_000


def at(day: str) -> float:
    return datetime.fromisoformat(day).replace(tzinfo=UTC).timestamp()


NOV = at("2026-11-28")
DEC = at("2026-12-02")


def entry(**changes):
    base = {
        "provider": "openai",
        "model": "gpt-new",
        "input_usd_per_mtok": "3.00",
        "cached_input_usd_per_mtok": "0.30",
        "output_usd_per_mtok": "15.00",
        "effective_from": None,
        "effective_until": None,
        "source_url": "https://example.com/pricing",
        "checked_on": "2026-11-29",
    }
    base.update(changes)
    return {k: v for k, v in base.items() if v is not DROP}


DROP = object()


def operator(**top):
    return {"version": "ops-1", **top}


def write(tmp_path, data) -> Path:
    path = tmp_path / "prices.operator.json"
    path.write_text(data if isinstance(data, str) else json.dumps(data))
    return path


def refused(data) -> str:
    with pytest.raises(PriceFileError) as info:
        parse_operator(data)
    return str(info.value)


def builtin() -> dict:
    return price_file.builtin_data()


# The shipped files


def test_shipped_prices_json_passes_validation():
    parsed = parse_builtin(builtin())
    assert parsed.version == "2026-11-28"
    assert len(parsed.models) == len(builtin()["models"])
    assert all(e.price.origin == "repository" for e in parsed.models)
    table = PriceTable.load_default()
    assert table.operator_version is None
    assert table.tier_models == {} and table.allowed_models == {}


def test_bad_repository_edit_is_caught_at_load():
    data = builtin()
    data["models"][2]["output_usd_per_mtok"] = 5.0
    with pytest.raises(PriceFileError, match=r"^prices\.json: models\[2\]\.output_usd_per_mtok"):
        PriceTable(data)
    data = builtin()
    data["tiers"][1]["discount"] = "1.5"
    with pytest.raises(PriceFileError, match=r"tiers\[1\]\.discount: must be below 1"):
        PriceTable(data)
    data = builtin()
    data["tiers"][1]["applies_to"] = ["input", "outptu"]
    with pytest.raises(PriceFileError, match=r"tiers\[1\]\.applies_to\[1\]"):
        PriceTable(data)


def test_example_file_loads():
    table = PriceTable.load(EXAMPLE)
    assert table.operator_version == "example-2026-11-29"
    assert table.added == {("openai", "gpt-6.3-example")}
    assert table.overridden == {("google", "gemini-3.5-flash")}
    assert table.tier_additions("openai", "2h") == {"gpt-6.3-example"}
    assert table.model_allowed("openai", "gpt-6.3-example")
    assert not table.model_allowed("openai", "gpt-6-luna")
    assert table.model_allowed("google", "anything")
    jan = at("2027-01-02")
    assert table.model_price("openai", "gpt-6.3-example", NOV).input == Decimal("3.00")
    assert table.model_price("openai", "gpt-6.3-example", jan).input == Decimal("2.50")
    override = table.model_price("google", "gemini-3.5-flash", NOV)
    assert override.origin == "operator" and override.source_url.startswith("contract")
    summary = table.summary()
    assert summary == {
        "price_table_version": "2026-11-28",
        "operator_price_version": "example-2026-11-29",
        "operator_models_overridden": 1,
        "operator_models_added": 1,
        "tier_models_added": 1,
        "allowed_models_providers": ["openai"],
    }


# File level errors


def test_missing_file(tmp_path):
    with pytest.raises(PriceFileError, match=r"^BROKER_PRICE_FILE: file not found: .*nope\.json"):
        read_operator(tmp_path / "nope.json")


def test_directory_is_refused(tmp_path):
    with pytest.raises(PriceFileError, match="not a regular file"):
        read_operator(tmp_path)


def test_oversize_file(tmp_path):
    path = tmp_path / "big.json"
    path.write_text(json.dumps(operator()) + " " * MAX_FILE_BYTES)
    with pytest.raises(PriceFileError, match="larger than 1 MiB"):
        read_operator(path)


def test_file_of_exactly_the_limit_is_read(tmp_path):
    text = json.dumps(operator())
    path = tmp_path / "edge.json"
    path.write_text(text + " " * (MAX_FILE_BYTES - len(text)))
    assert read_operator(path).version == "ops-1"


def test_bad_json(tmp_path):
    with pytest.raises(PriceFileError, match=r"^BROKER_PRICE_FILE: not valid JSON: .* line 1"):
        read_operator(write(tmp_path, '{"version": "x",}'))


def test_not_utf8(tmp_path):
    path = tmp_path / "latin.json"
    path.write_bytes(b'{"version": "caf\xe9"}')
    with pytest.raises(PriceFileError, match="not UTF-8"):
        read_operator(path)


def test_duplicate_key(tmp_path):
    text = '{"version": "a", "models": [], "version": "b"}'
    with pytest.raises(PriceFileError, match='duplicate key "version"'):
        read_operator(write(tmp_path, text))


@pytest.mark.parametrize("digits", [101, 4301, 5000])
def test_huge_integer_is_a_price_file_error_without_the_value(tmp_path, digits):
    # Python's int() stops at 4300 digits with a bare ValueError; the decoder must not
    # let that, or any other ValueError, escape as something other than PriceFileError.
    number = "9" * digits
    text = json.dumps(operator(models=[entry(long_context_threshold=1)]))
    text = text.replace('"long_context_threshold": 1', f'"long_context_threshold": {number}')
    with pytest.raises(PriceFileError) as info:
        read_operator(write(tmp_path, text))
    message = str(info.value)
    assert message == "BROKER_PRICE_FILE: an integer has more than 100 digits"
    assert "9" * 10 not in message


def test_an_integer_of_exactly_100_digits_still_decodes(tmp_path):
    text = json.dumps(operator(models=[entry(long_context_threshold=10**99)]))
    (parsed,) = read_operator(write(tmp_path, text)).models
    assert parsed.price.long_context_threshold == 10**99


def test_any_decoder_value_error_names_the_source(monkeypatch):
    def broken(*args, **kwargs):
        raise ValueError("secret-file-content")

    monkeypatch.setattr(price_file.json, "loads", broken)
    with pytest.raises(PriceFileError) as info:
        price_file.decode("{}", "BROKER_PRICE_FILE")
    assert str(info.value) == "BROKER_PRICE_FILE: not valid JSON"


def test_nan_is_refused(tmp_path):
    text = '{"version": "a", "models": [{"input_usd_per_mtok": NaN}]}'
    with pytest.raises(PriceFileError, match="NaN and Infinity"):
        read_operator(write(tmp_path, text))


def test_top_level_must_be_object():
    assert "must be a JSON object" in refused([1, 2])


def test_version_required_and_bounded():
    assert refused({"models": []}) == "BROKER_PRICE_FILE: version: is required"
    assert "version" in refused({"version": ""})
    assert "up to 64" in refused({"version": "v" * 65})
    assert "control characters" in refused({"version": "v\x07"})


def test_unknown_top_level_key():
    message = refused(operator(note="hi"))
    assert 'unknown key "note"' in message
    assert "allowed: allowed_models, models, tier_models, version" in message


def test_tiers_key_is_refused_with_reason():
    message = refused(operator(tiers=[]))
    assert message.startswith("BROKER_PRICE_FILE: tiers: tier discounts cannot be set here")
    assert "follow the vendor" in message and "repository" in message


# Entry errors


def test_unknown_entry_key():
    message = refused(operator(models=[entry(input_usd_per_mtok_x="1")]))
    assert 'models[0]: unknown key "input_usd_per_mtok_x"' in message


def test_required_entry_keys():
    for key in ("effective_from", "effective_until", "source_url", "checked_on", "provider"):
        message = refused(operator(models=[entry(**{key: DROP})]))
        assert message == f"BROKER_PRICE_FILE: models[0].{key}: is required"


def test_json_number_price_is_refused():
    message = refused(operator(models=[entry(), entry(model="m2", input_usd_per_mtok=2.5)]))
    assert message == (
        'BROKER_PRICE_FILE: models[1].input_usd_per_mtok: must be a decimal string such as "2.50"'
    )


@pytest.mark.parametrize("value", ["1e3", " 2.50", "2.", ".5", "NaN", "Infinity", "", "0x10"])
def test_price_format(value):
    message = refused(operator(models=[entry(output_usd_per_mtok=value)]))
    assert "models[0].output_usd_per_mtok: must be a decimal string" in message


def test_negative_price_does_not_echo_the_value():
    message = refused(operator(models=[entry(cached_input_usd_per_mtok="-7.25")]))
    assert message == "BROKER_PRICE_FILE: models[0].cached_input_usd_per_mtok: must be 0 or more"
    assert "7.25" not in message


def test_price_upper_bound():
    assert "must be below 100000" in refused(operator(models=[entry(input_usd_per_mtok="100000")]))
    ok = parse_operator(operator(models=[entry(input_usd_per_mtok="99999.99")]))
    assert ok.models[0].price.input == Decimal("99999.99")


def test_optional_price_null_or_absent():
    parsed = parse_operator(operator(models=[entry(cache_write_30m_usd_per_mtok=None)]))
    assert parsed.models[0].price.cache_write_30m is None
    assert parsed.models[0].price.cache_write_12h is None
    message = refused(operator(models=[entry(cache_write_12h_usd_per_mtok=1)]))
    assert "models[0].cache_write_12h_usd_per_mtok: must be a decimal string" in message


def test_naive_datetime_is_refused():
    message = refused(operator(models=[entry(effective_from="2026-12-01T00:00:00")]))
    assert "models[0].effective_from: needs a UTC offset or Z" in message
    date_only = refused(operator(models=[entry(effective_until="2026-12-01")]))
    assert "models[0].effective_until: needs a UTC offset or Z" in date_only
    assert "ISO 8601" in refused(operator(models=[entry(effective_from="tomorrow")]))
    assert "ISO 8601" in refused(operator(models=[entry(effective_from=1764547200)]))


def test_offsets_are_honoured():
    parsed = parse_operator(
        operator(models=[entry(effective_from="2026-12-01T01:00:00+01:00", effective_until=None)])
    )
    assert parsed.models[0].price.effective_from == at("2026-12-01")


def test_from_must_be_before_until():
    same = "2026-12-01T00:00:00Z"
    message = refused(operator(models=[entry(effective_from=same, effective_until=same)]))
    assert message == "BROKER_PRICE_FILE: models[0].effective_from: must be before effective_until"
    later = refused(
        operator(models=[entry(effective_from="2027-01-01T00:00:00Z", effective_until=same)])
    )
    assert "must be before effective_until" in later


def test_overlap_in_operator_file():
    first = entry(effective_until="2027-01-01T00:00:00Z")
    second = entry(effective_from="2026-12-15T00:00:00Z")
    message = refused(operator(models=[first, second]))
    assert message.startswith("BROKER_PRICE_FILE: models[1]: the period for openai")
    assert "overlaps models[0]" in message
    # Two open-ended entries overlap too.
    assert "overlaps" in refused(operator(models=[entry(), entry()]))
    # Adjacent periods do not: until is exclusive.
    adjacent = entry(effective_from="2027-01-01T00:00:00Z")
    assert len(parse_operator(operator(models=[first, adjacent])).models) == 2


def test_overlap_is_checked_on_the_merged_table():
    data = builtin()
    parsed = parse_builtin(data)
    carbon = [e for e in parsed.models if e.price.model == "gemini-4-carbon"]
    assert len(carbon) == 2
    late = parse_operator(
        operator(
            models=[
                entry(
                    provider="google",
                    model="gemini-4-carbon",
                    effective_from="2026-11-01T00:00:00Z",
                )
            ]
        )
    )
    mixed = [carbon[0], Entry("BROKER_PRICE_FILE", "models[0]", late.models[0].price)]
    with pytest.raises(PriceFileError, match=r"overlaps prices\.json models\[\d+\]"):
        check_periods(mixed)
    # Through the real merge the operator entries replace both periods; on their own
    # they leave the time before 2026-11-01 unpriced, so the merge refuses them.
    with pytest.raises(PriceFileError, match="do not cover the open start to 2026-11-01"):
        PriceTable(data, late)
    early = entry(
        provider="google", model="gemini-4-carbon", effective_until="2026-11-01T00:00:00Z"
    )
    late_entry = entry(
        provider="google", model="gemini-4-carbon", effective_from="2026-11-01T00:00:00Z"
    )
    table = PriceTable(data, parse_operator(operator(models=[early, late_entry])))
    origins = [m.origin for m in table.models if m.model == "gemini-4-carbon"]
    assert origins == ["operator", "operator"]


def test_unknown_provider():
    assert refused(operator(models=[entry(provider="azure")])) == (
        "BROKER_PRICE_FILE: models[0].provider: must be one of openai, google, fake"
    )


@pytest.mark.parametrize("model", ["", "a" * 129, "gpt 6", "gpt\n6", "gpt#6", 7])
def test_bad_model_id(model):
    message = refused(operator(models=[entry(model=model)]))
    assert "models[0].model: must be a model id of 1 to 128 characters" in message


def test_good_model_ids():
    for model in ("ft:gpt-6.2-sol:org:x:abc", "a", "x" * 128, "pub/model@v1_2"):
        assert parse_operator(operator(models=[entry(model=model)])).models[0].price.model == model


def test_source_and_checked_on():
    assert "source_url: must be a source" in refused(operator(models=[entry(source_url="")]))
    assert "up to 500" in refused(operator(models=[entry(source_url="x" * 501)]))
    assert "control characters" in refused(operator(models=[entry(source_url="a\tb")]))
    contract = parse_operator(operator(models=[entry(source_url="contract C-1")]))
    assert contract.models[0].price.source_url == "contract C-1"
    for day in ("2026-13-01", "29-11-2026", "20261129", None):
        assert "checked_on: must be a date YYYY-MM-DD" in refused(
            operator(models=[entry(checked_on=day)])
        )


def test_long_context_rules():
    message = refused(operator(models=[entry(long_context_output_usd_per_mtok="20.00")]))
    assert "long_context_threshold: is required when a long-context price is set" in message
    for bad in (0, -1, True, "200000", 1.5):
        assert "positive integer" in refused(operator(models=[entry(long_context_threshold=bad)]))
    ok = parse_operator(
        operator(
            models=[entry(long_context_threshold=200_000, long_context_input_usd_per_mtok="6.00")]
        )
    )
    assert ok.models[0].price.long_context_threshold == 200_000


def test_entry_and_lists_must_have_the_right_shape():
    assert "models: must be a JSON list" in refused(operator(models={}))
    assert "models[0]: must be a JSON object" in refused(operator(models=["x"]))
    assert "tier_models: must be a JSON object" in refused(operator(tier_models=[]))
    assert 'tier_models["openai/2h"]: must be a JSON list' in refused(
        operator(tier_models={"openai/2h": "gpt-x"})
    )


# tier_models and allowed_models


def test_unknown_tier_key():
    message = refused(operator(tier_models={"openai/4h": ["gpt-new"]}))
    assert message.startswith('BROKER_PRICE_FILE: tier_models["openai/4h"]: is not a known tier')
    assert "openai/2h" in message and "google/deferred" in message


def test_any_model_tier_key():
    message = refused(operator(tier_models={"openai/soonest": ["gpt-new"]}))
    assert 'tier_models["openai/soonest"]: accepts any model' in message
    assert "google/standard" in refused(operator(tier_models={"google/standard": ["g"]}))


def test_tier_model_list_rules():
    assert "at least one model" in refused(operator(tier_models={"openai/2h": []}))
    assert 'lists "gpt-new" twice' in refused(
        operator(tier_models={"openai/2h": ["gpt-new", "gpt-new"]})
    )
    assert 'tier_models["openai/2h"][1]: must be a model id' in refused(
        operator(tier_models={"openai/2h": ["gpt-new", "bad id"]})
    )


def test_empty_allowed_list():
    message = refused(operator(allowed_models={"openai": []}))
    assert message.startswith('BROKER_PRICE_FILE: allowed_models["openai"]: must list at least')
    assert "disable the provider instead" in message


def test_allowed_models_provider_must_be_known():
    message = refused(operator(allowed_models={"azure": ["x"]}))
    assert 'allowed_models["azure"]: must be one of openai, google, fake' in message


def test_odd_keys_are_escaped_in_messages():
    message = refused(operator(tier_models={"bad\nkey": ["x"]}))
    assert "\n" not in message and '"bad\\nkey"' in message


# Merging and use


def test_override_replaces_every_built_in_period():
    table = PriceTable(
        builtin(),
        parse_operator(
            operator(
                models=[
                    entry(
                        provider="google",
                        model="gemini-4-carbon",
                        input_usd_per_mtok="1.00",
                        cached_input_usd_per_mtok="0.05",
                        output_usd_per_mtok="5.00",
                        source_url="contract C-7",
                    )
                ]
            )
        ),
    )
    for when in (NOV, DEC):
        price = table.model_price("google", "gemini-4-carbon", when)
        assert price.input == Decimal("1.00") and price.origin == "operator"
        assert price.source_url == "contract C-7"
    assert len([m for m in table.models if m.model == "gemini-4-carbon"]) == 1
    # Other built-in entries stay, with their periods.
    assert table.model_price("google", "gemini-4-argon", DEC).input == Decimal("4.00")
    assert table.model_price("google", "gemini-4-argon", DEC).origin == "repository"
    assert table.overridden == {("google", "gemini-4-carbon")} and table.added == frozenset()


def tier_table() -> PriceTable:
    return PriceTable(
        builtin(),
        parse_operator(operator(models=[entry()], tier_models={"openai/2h": ["gpt-new"]})),
    )


def test_tier_addition_makes_2h_available_with_discount_and_cost():
    table = tier_table()
    by_key = {t.key: t for t in catalogue(table)}
    assert by_key["openai/2h"].supports("gpt-new")
    assert not by_key["openai/8h"].supports("gpt-new")
    assert by_key["openai/2h"].supports("gpt-6.2-astra")
    estimate = estimate_tokens("x" * 4 * M, None, M, 1)
    decision = choose(
        models={"openai": "gpt-new"},
        prices=table,
        turns_expected=1,
        estimate=estimate,
        now=NOV,
        deadline=None,
        explicit_tier="2h",
    )
    assert decision.tier.key == "openai/2h"
    assert decision.tier.discount == Decimal("0.30")
    # 1M input at 3.00 plus 1M output at 15.00, 30 % off both.
    assert decision.cost.standard_usd == Decimal("18")
    assert decision.cost.tier_usd == Decimal("12.6")
    cost = table.cost("openai", "gpt-new", "2h", Usage(input_tokens=M, output_tokens=M), NOV)
    assert cost.savings_usd == Decimal("5.4")
    # Without the addition the same model only gets soonest.
    with pytest.raises(NoTierFits, match="not available"):
        choose(
            models={"openai": "gpt-new"},
            prices=PriceTable.load_default(),
            turns_expected=1,
            estimate=estimate,
            now=NOV,
            deadline=None,
            explicit_tier="2h",
        )


def test_tier_addition_of_a_built_in_model_is_harmless():
    table = PriceTable(
        builtin(), parse_operator(operator(tier_models={"openai/2h": ["gpt-6.2-astra"]}))
    )
    by_key = {t.key: t for t in catalogue(table)}
    assert by_key["openai/2h"].models == {
        "gpt-6.2-astra",
        "gpt-6.2-sol",
        "gpt-6.1-terra",
        "gpt-6-luna",
    }


def allowed_table() -> PriceTable:
    return PriceTable(
        builtin(), parse_operator(operator(allowed_models={"openai": ["gpt-6.2-sol"]}))
    )


def pick(models, prices):
    return choose(
        models=models,
        prices=prices,
        turns_expected=1,
        estimate=estimate_tokens("x" * 400, None, 1000, 1),
        now=NOV,
        deadline=NOV + 48 * 3600,
        explicit_tier=None,
    )


def test_allowed_models_for_one_provider():
    table = allowed_table()
    with pytest.raises(
        NoTierFits, match=r"model 'gpt-6\.2-astra' is not allowed for provider openai"
    ):
        pick({"openai": "gpt-6.2-astra"}, table)
    assert pick({"openai": "gpt-6.2-sol"}, table).model == "gpt-6.2-sol"
    # Providers not listed keep accepting any model.
    assert pick({"google": "gemini-4-argon"}, table).provider == "google"


def test_allowed_models_for_auto_skips_and_refuses_when_none_left():
    table = allowed_table()
    decision = pick({"openai": "gpt-6.2-astra", "google": "gemini-4-argon"}, table)
    assert decision.provider == "google"
    assert "not allowed by the operator price file: openai:gpt-6.2-astra" in decision.reason
    no_limits = pick({"openai": "gpt-6.2-astra", "google": "gemini-4-argon"}, tier_table())
    assert "not allowed" not in no_limits.reason
    both = PriceTable(
        builtin(),
        parse_operator(
            operator(allowed_models={"openai": ["gpt-6.2-sol"], "google": ["gemini-4-neon"]})
        ),
    )
    with pytest.raises(NoTierFits, match=r"none of the models is allowed: openai:gpt-6\.2-astra, "):
        pick({"openai": "gpt-6.2-astra", "google": "gemini-4-argon"}, both)


# Operator overrides must cover the built-in periods they replace


def carbon(**changes):
    return entry(provider="google", model="gemini-4-carbon", **changes)


def coverage_refused(*entries) -> str:
    with pytest.raises(PriceFileError) as info:
        PriceTable(builtin(), parse_operator(operator(models=list(entries))))
    return str(info.value)


def test_a_future_only_override_is_refused_naming_the_gap():
    # Built-in: null to 2026-12-01 and 2026-12-01 to null. A future price alone would
    # leave every turn before it unpriced, for good in the frozen ledger.
    message = coverage_refused(carbon(effective_from="2026-12-01T00:00:00Z"))
    assert message == (
        "BROKER_PRICE_FILE: models: google/gemini-4-carbon: the operator entries replace "
        "the built-in prices but do not cover the open start to 2026-12-01T00:00:00Z; "
        "restate that period"
    )


def test_gaps_inside_and_at_the_end_are_named():
    message = coverage_refused(
        carbon(effective_until="2026-10-01T00:00:00Z"),
        carbon(effective_from="2026-12-01T00:00:00Z", effective_until="2027-01-01T00:00:00Z"),
    )
    assert "google/gemini-4-carbon" in message
    assert (
        "do not cover 2026-10-01T00:00:00Z to 2026-12-01T00:00:00Z, "
        "2027-01-01T00:00:00Z to the open end; restate those periods"
    ) in message
    # No price value is repeated.
    assert "3.00" not in message and "15.00" not in message


def test_a_bounded_built_in_period_needs_only_that_span():
    from deferred_broker.price_file import check_coverage

    data = builtin()
    data["models"].append(
        entry(
            provider="fake",
            model="fake-bounded",
            effective_from="2026-01-01T00:00:00Z",
            effective_until="2026-06-01T00:00:00Z",
        )
    )
    parsed = parse_builtin(data)
    ok = parse_operator(
        operator(
            models=[
                entry(
                    provider="fake",
                    model="fake-bounded",
                    effective_from=None,
                    effective_until="2026-03-01T00:00:00Z",
                ),
                entry(
                    provider="fake",
                    model="fake-bounded",
                    effective_from="2026-03-01T00:00:00Z",
                    effective_until=None,
                ),
            ]
        )
    )
    check_coverage(parsed.models, ok.models)  # wider than the built-in span is fine
    short = parse_operator(
        operator(
            models=[
                entry(
                    provider="fake",
                    model="fake-bounded",
                    effective_from="2026-02-01T00:00:00Z",
                    effective_until=None,
                ),
            ]
        )
    )
    with pytest.raises(PriceFileError, match="2026-01-01T00:00:00Z to 2026-02-01T00:00:00Z"):
        check_coverage(parsed.models, short.models)


def test_full_restatement_and_open_overrides_are_accepted():
    table = PriceTable(
        builtin(),
        parse_operator(
            operator(
                models=[
                    carbon(effective_until="2026-12-01T00:00:00Z"),
                    carbon(effective_from="2026-12-01T00:00:00Z", input_usd_per_mtok="1.00"),
                ]
            )
        ),
    )
    assert table.model_price("google", "gemini-4-carbon", NOV).input == Decimal("3.00")
    assert table.model_price("google", "gemini-4-carbon", DEC).input == Decimal("1.00")
    # New models have no built-in period to cover.
    added = PriceTable(
        builtin(), parse_operator(operator(models=[entry(effective_from="2027-01-01T00:00:00Z")]))
    )
    assert added.added == frozenset({("openai", "gpt-new")})
