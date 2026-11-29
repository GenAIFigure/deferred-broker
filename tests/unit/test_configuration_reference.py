"""Every environment variable the broker reads is documented in the configuration
reference and listed in .env.example."""

from __future__ import annotations

import re
from pathlib import Path

from deferred_broker.config import Settings

ROOT = Path(__file__).resolve().parents[2]
# Refused at startup when set, so operators need to find it in both places.
REFUSED = {"BROKER_WEBHOOK_SECRET"}


def variables() -> set[str]:
    names = {field.alias for field in Settings.model_fields.values() if field.alias}
    return names | REFUSED


def test_settings_read_only_documented_names():
    assert all(re.fullmatch(r"(BROKER|OPENAI|GOOGLE)_[A-Z_]+", name) for name in variables())


def test_every_variable_has_a_row_in_the_configuration_reference():
    text = (ROOT / "docs" / "configuration.md").read_text(encoding="utf-8")
    rows = set(re.findall(r"^\| `([A-Z_]+)` \|", text, flags=re.MULTILINE))
    assert variables() - rows == set()


def test_every_variable_is_listed_in_the_env_example():
    text = (ROOT / ".env.example").read_text(encoding="utf-8")
    listed = set(re.findall(r"^#? ?([A-Z][A-Z_]+)=", text, flags=re.MULTILINE))
    assert variables() - listed == set()
