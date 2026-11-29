"""The receiver verification snippet in the API reference accepts the broker's own
signatures, with a whsec_ key and with a raw secret, and refuses a changed body."""

from __future__ import annotations

import base64
import re
import time
from pathlib import Path
from typing import Any

import pytest

from deferred_broker.webhooks import sign

API = Path(__file__).resolve().parents[2] / "docs" / "api.md"
SECRET = "whsec_" + base64.b64encode(b"0123456789abcdef0123456789abcdef").decode()
BODY = b'{"type": "job.completed"}'


def snippet() -> dict[str, Any]:
    text = API.read_text(encoding="utf-8")
    found = re.search(r"Verify a delivery:\n\n```python\n(.*?)```", text, re.S)
    assert found is not None
    namespace: dict[str, Any] = {}
    exec(found.group(1), namespace)  # noqa: S102 (our own documentation)
    return namespace


def headers(secret: str, ts: int) -> dict[str, str]:
    return {
        "webhook-id": "msg_1",
        "webhook-timestamp": str(ts),
        "webhook-signature": sign(secret, "msg_1", ts, BODY),
    }


def test_the_snippet_accepts_a_broker_signature_and_refuses_a_changed_body():
    verify = snippet()["verify"]
    now = int(time.time())
    assert verify(SECRET, headers(SECRET, now), BODY)
    assert not verify(SECRET, headers(SECRET, now), BODY + b"x")


def test_the_snippet_accepts_a_raw_secret_and_refuses_a_stale_timestamp():
    verify = snippet()["verify"]
    now = int(time.time())
    assert verify("raw-secret", headers("raw-secret", now), BODY)
    assert not verify("raw-secret", headers("raw-secret", now - 3600), BODY)


@pytest.mark.parametrize(
    "malformed",
    [
        {},
        {"webhook-id": "msg_1", "webhook-timestamp": "NOW"},
        {"webhook-timestamp": "NOW", "webhook-signature": "v1,x"},
        {"webhook-id": "msg_1", "webhook-signature": "v1,x"},
        {"webhook-id": "msg_1", "webhook-timestamp": "abc", "webhook-signature": "v1,x"},
        {"webhook-id": "msg_1", "webhook-timestamp": "-5", "webhook-signature": "v1,x"},
        {"webhook-id": "msg_1", "webhook-timestamp": "9" * 5000, "webhook-signature": "v1,x"},
        {"webhook-id": "msg_1", "webhook-timestamp": "١٢", "webhook-signature": "v1,x"},
        {"webhook-id": "msg_1", "webhook-timestamp": "NOW", "webhook-signature": "v1,é"},
        {"webhook-id": "msg_1", "webhook-timestamp": "NOW", "webhook-signature": ""},
    ],
    ids=[
        "no headers",
        "no signature",
        "no id",
        "no timestamp",
        "letters in the timestamp",
        "signed timestamp",
        "timestamp past the int digit limit",
        "non-ASCII digits",
        "non-ASCII signature",
        "empty signature",
    ],
)
def test_the_snippet_returns_false_for_malformed_headers(malformed: dict[str, str]):
    verify = snippet()["verify"]
    now = str(int(time.time()))
    headers = {name: value.replace("NOW", now) for name, value in malformed.items()}
    assert verify(SECRET, headers, BODY) is False


def test_the_snippet_returns_false_for_a_key_that_is_not_base64():
    verify = snippet()["verify"]
    now = int(time.time())
    assert verify("whsec_not base64!", headers(SECRET, now), BODY) is False
