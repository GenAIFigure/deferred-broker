"""The operator price file shown in the configuration reference is the example file,
and the example passes the startup validation."""

from __future__ import annotations

import json
import re
from pathlib import Path

from deferred_broker.pricing import PriceTable

ROOT = Path(__file__).resolve().parents[2]
EXAMPLE = ROOT / "examples" / "prices.operator.example.json"


def test_the_documented_file_is_the_example_file():
    text = (ROOT / "docs" / "configuration.md").read_text(encoding="utf-8")
    blocks = re.findall(r"^```json\n(.*?)^```", text, flags=re.MULTILINE | re.DOTALL)
    assert len(blocks) == 1
    assert json.loads(blocks[0]) == json.loads(EXAMPLE.read_text(encoding="utf-8"))


def test_the_example_loads_as_an_operator_price_file():
    table = PriceTable.load(EXAMPLE)
    assert table.operator_version == "example-2026-11-29"
