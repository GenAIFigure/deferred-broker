import pytest
from pydantic import ValidationError

from deferred_broker.config import Settings

TOKEN = "x" * 32


def test_defaults_and_env_names():
    s = Settings.from_env({"BROKER_API_TOKEN": TOKEN})
    assert s.max_output_tokens == 4096
    assert s.fake_enabled is True
    assert s.openai_enabled is False
    assert s.google_enabled is False
    assert s.webhook_allow_http is False
    assert s.webhook_allow_private is False


def test_token_required_and_long_enough():
    with pytest.raises(ValidationError):
        Settings.from_env({})
    with pytest.raises(ValidationError):
        Settings.from_env({"BROKER_API_TOKEN": "short"})


def test_secrets_are_secretstr_and_hidden_in_repr():
    s = Settings.from_env({"BROKER_API_TOKEN": TOKEN, "OPENAI_API_KEY": "sk-abcdefghijkl"})
    assert "sk-abcdefghijkl" not in repr(s)
    assert s.openai_api_key is not None
    assert s.openai_api_key.get_secret_value() == "sk-abcdefghijkl"
    assert s.openai_enabled


def test_empty_values_mean_unset():
    s = Settings.from_env(
        {"BROKER_API_TOKEN": TOKEN, "OPENAI_API_KEY": "", "GOOGLE_PROJECT_ID": " "}
    )
    assert s.openai_api_key is None
    assert s.google_project_id is None


def test_google_needs_project_and_credential_route():
    base = {"BROKER_API_TOKEN": TOKEN, "GOOGLE_PROJECT_ID": "p1"}
    assert not Settings.from_env(base).google_enabled
    assert Settings.from_env({**base, "GOOGLE_ACCESS_TOKEN": "ya29.token"}).google_enabled
    assert Settings.from_env({**base, "BROKER_GOOGLE_ADC": "true"}).google_enabled


def test_ports_and_booleans_parse():
    s = Settings.from_env(
        {
            "BROKER_API_TOKEN": TOKEN,
            "BROKER_WEBHOOK_ALLOWED_PORTS": "443, 8443",
            "BROKER_FAKE_ENABLED": "false",
        }
    )
    assert s.webhook_allowed_ports == frozenset({443, 8443})
    assert s.fake_enabled is False


def test_secret_values_lists_every_secret():
    s = Settings.from_env(
        {
            "BROKER_API_TOKEN": TOKEN,
            "OPENAI_API_KEY": "sk-1",
            "OPENAI_WEBHOOK_SECRET": "whsec_x",
            "GOOGLE_ACCESS_TOKEN": "ya29.y",
            "BROKER_WEBHOOK_SECRET": "z",
        }
    )
    assert set(s.secret_values()) == {TOKEN, "sk-1", "whsec_x", "ya29.y", "z"}


def test_build_providers_follows_configuration():
    from deferred_broker.app import build_providers

    assert set(build_providers(Settings.from_env({"BROKER_API_TOKEN": TOKEN}))) == {"fake"}
    full = Settings.from_env(
        {
            "BROKER_API_TOKEN": TOKEN,
            "BROKER_FAKE_ENABLED": "false",
            "OPENAI_API_KEY": "sk-abcdefghijkl",
            "GOOGLE_PROJECT_ID": "p1",
            "GOOGLE_ACCESS_TOKEN": "ya29.x",
        }
    )
    assert set(build_providers(full)) == {"openai", "google"}
