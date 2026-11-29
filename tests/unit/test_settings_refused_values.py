"""Settings that would only fail later are refused when the configuration is loaded, with
the same validation error as every other invalid setting: a blank database path, and a
number setting that is infinite or not a number. The float check walks every float
field, so a setting added later is covered too."""

from __future__ import annotations

import typing

import pytest
from pydantic import ValidationError

from deferred_broker.config import Settings

TOKEN = "x" * 32


def refused(env: dict[str, str]) -> ValidationError:
    with pytest.raises(ValidationError) as caught:
        Settings.from_env({"BROKER_API_TOKEN": TOKEN, **env})
    return caught.value


def fields_of(error: ValidationError) -> set[object]:
    return {e["loc"][0] for e in error.errors() if e["loc"]}


@pytest.mark.parametrize("blank", ["", " ", "\t \n"])
def test_a_blank_database_path_is_refused_at_load(blank):
    error = refused({"BROKER_DB_PATH": blank})
    assert fields_of(error) == {"BROKER_DB_PATH"}
    assert "BROKER_DB_PATH" in str(error)


def test_an_unset_database_path_keeps_the_default():
    assert Settings.from_env({"BROKER_API_TOKEN": TOKEN}).db_path == "broker.db"


def float_settings() -> list[str]:
    aliases = []
    for field in Settings.model_fields.values():
        annotation = field.annotation
        if annotation is float or float in typing.get_args(annotation):
            assert field.alias is not None
            aliases.append(field.alias)
    return aliases


def test_the_walk_finds_the_float_settings():
    found = float_settings()
    assert "BROKER_POLL_SCAN_SECONDS" in found and "BROKER_RETENTION_DAYS" in found
    assert len(found) >= 16


@pytest.mark.parametrize("value", ["inf", "Infinity", "-inf", "nan", "NaN"])
@pytest.mark.parametrize("alias", float_settings())
def test_every_float_setting_refuses_a_non_finite_value(alias, value):
    error = refused({alias: value})
    assert alias in fields_of(error)


# The largest integer SQLite stores; a setting above it starts and then fails every write
# that binds it (BROKER_MAX_OUTPUT_TOKENS is stored with each turn).
SQLITE_MAX = 2**63 - 1


def integer_settings() -> list[str]:
    aliases = []
    for field in Settings.model_fields.values():
        annotation = field.annotation
        if annotation is int or int in typing.get_args(annotation):
            assert field.alias is not None
            aliases.append(field.alias)
    return aliases


def test_the_walk_finds_the_integer_settings():
    found = integer_settings()
    assert "BROKER_MAX_OUTPUT_TOKENS" in found and "BROKER_PURGE_BATCH" in found
    assert len(found) >= 10


@pytest.mark.parametrize("value", [str(SQLITE_MAX + 1), str(10**30), "-" + str(SQLITE_MAX + 2)])
@pytest.mark.parametrize("alias", integer_settings())
def test_every_integer_setting_refuses_a_value_sqlite_cannot_store(alias, value):
    error = refused({alias: value})
    assert alias in fields_of(error)


async def test_the_largest_accepted_output_cap_can_still_be_stored(make_settings):
    from conftest import AUTH, running

    settings = make_settings(BROKER_MAX_OUTPUT_TOKENS=str(SQLITE_MAX))
    body = {"provider": "fake", "model": "fake-ok", "input": "hi", "tier": "soonest"}
    async with running(settings) as (client, _):
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 202, response.text
        assert response.json()["max_output_tokens"] == SQLITE_MAX


def test_the_port_list_is_bounded_as_well():
    error = refused({"BROKER_WEBHOOK_ALLOWED_PORTS": f"443,{SQLITE_MAX + 1}"})
    assert "BROKER_WEBHOOK_ALLOWED_PORTS" in str(error)
