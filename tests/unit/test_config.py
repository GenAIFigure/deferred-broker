import base64
import json

import pytest
from pydantic import ValidationError

from deferred_broker.config import Settings

TOKEN = "x" * 32
OUT_1 = "whsec_" + base64.b64encode(b"outbound-key-one-0123456789").decode()
OUT_2 = "whsec_" + base64.b64encode(b"outbound-key-two-0123456789").decode()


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
            "OPENAI_WEBHOOK_SECRET": "whsec_c2VjcmV0",
            "GOOGLE_ACCESS_TOKEN": "ya29.y",
            "BROKER_WEBHOOK_ENDPOINTS": json.dumps({"https://h.example.com": [OUT_1, OUT_2]}),
        }
    )
    assert set(s.secret_values()) == {TOKEN, "sk-1", "whsec_c2VjcmV0", "ya29.y", OUT_1, OUT_2}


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


def test_max_fetch_failures_default_and_bounds():
    assert Settings.from_env({"BROKER_API_TOKEN": TOKEN}).poll_max_fetch_failures == 200
    custom = Settings.from_env({"BROKER_API_TOKEN": TOKEN, "BROKER_POLL_MAX_FETCH_FAILURES": "7"})
    assert custom.poll_max_fetch_failures == 7
    for bad in ("0", "-1", "many"):
        with pytest.raises(ValidationError):
            Settings.from_env({"BROKER_API_TOKEN": TOKEN, "BROKER_POLL_MAX_FETCH_FAILURES": bad})


def test_rejected_values_are_not_echoed():
    with pytest.raises(ValidationError) as caught:
        Settings.from_env({"BROKER_API_TOKEN": "short-secret"})
    assert "short-secret" not in str(caught.value)


def test_bad_inbound_whsec_secret_fails_at_startup_without_echoing_it():
    import pytest

    from deferred_broker.config import Settings

    env = {"BROKER_API_TOKEN": "t" * 32, "OPENAI_WEBHOOK_SECRET": "whsec_abcde"}
    with pytest.raises(ValueError) as info:
        Settings.from_env(env)
    assert "OPENAI_WEBHOOK_SECRET" in str(info.value)
    assert "abcde" not in str(info.value)


@pytest.mark.parametrize(
    "env",
    [
        {"BROKER_WEBHOOK_ALLOWED_PORTS": "443,s3cr3t-value"},
        {"BROKER_WEBHOOK_ALLOWED_PORTS": "0"},
        {"BROKER_WEBHOOK_ALLOWED_PORTS": "70000"},
        {"BROKER_WEBHOOK_ALLOWED_PORTS": "-1"},
        {"BROKER_LOG_LEVEL": "s3cr3t-value"},
        {"BROKER_WEBHOOK_SECRET": "whsec_ab!!cd"},
        {"BROKER_WEBHOOK_SECRET": "whsec_####QUJD"},
    ],
)
def test_bad_values_are_refused_by_name_without_the_value(env):
    with pytest.raises(ValueError) as info:
        Settings.from_env({"BROKER_API_TOKEN": TOKEN, **env})
    ((name, value),) = env.items()
    assert name in str(info.value)
    assert value not in str(info.value) and "s3cr3t" not in str(info.value)


def test_ports_and_log_level_accepted():
    s = Settings.from_env(
        {
            "BROKER_API_TOKEN": TOKEN,
            "BROKER_WEBHOOK_ALLOWED_PORTS": "443, 8443",
            "BROKER_LOG_LEVEL": "debug",
        }
    )
    assert s.webhook_allowed_ports == frozenset({443, 8443})
    assert s.log_level == "DEBUG"


@pytest.mark.parametrize("bad", ["inf", "Infinity", "nan", "3601", "0", "-1"])
def test_fetch_timeout_is_finite_and_at_most_an_hour(bad):
    with pytest.raises(ValidationError):
        Settings.from_env({"BROKER_API_TOKEN": TOKEN, "BROKER_POLL_FETCH_TIMEOUT_SECONDS": bad})


def test_fetch_timeout_limits_are_accepted():
    env = {"BROKER_API_TOKEN": TOKEN}
    assert Settings.from_env(env).poll_fetch_timeout_seconds == 90.0
    top = Settings.from_env({**env, "BROKER_POLL_FETCH_TIMEOUT_SECONDS": "3600"})
    assert top.poll_fetch_timeout_seconds == 3600.0


@pytest.mark.parametrize("bad", ["0", "257", "100000"])
def test_poll_concurrency_is_bounded(bad):
    # due_turns and next_due_at bind one SQL variable per turn in flight.
    with pytest.raises(ValidationError):
        Settings.from_env({"BROKER_API_TOKEN": TOKEN, "BROKER_POLL_CONCURRENCY": bad})


def test_poll_concurrency_limits_are_accepted():
    env = {"BROKER_API_TOKEN": TOKEN}
    assert Settings.from_env(env).poll_concurrency == 8
    assert Settings.from_env({**env, "BROKER_POLL_CONCURRENCY": "256"}).poll_concurrency == 256
