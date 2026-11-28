import json
import logging

from deferred_broker.logging import (
    REDACTED,
    JsonFormatter,
    RedactingFilter,
    get_logger,
    redact,
    register_secrets,
    sanitise,
)


def test_header_patterns_redacted():
    text = (
        "Authorization: Bearer abcdefghijkl x-goog-api-key: AIzaSyA1234567890abcdefghij "
        "api-key=secretvalue"
    )
    out = redact(text)
    assert "abcdefghijkl" not in out
    assert "AIzaSyA1234567890abcdefghij" not in out
    assert "secretvalue" not in out
    assert out.count(REDACTED) == 3


def test_key_shapes_redacted():
    for secret in ["sk-proj-abcdefgh12345678", "ya29.a0AfH6SMBx", "whsec_c2VjcmV0c2VjcmV0"]:
        assert secret not in redact(f"value {secret} end")


def test_registered_secret_redacted_anywhere():
    register_secrets(["plain-registered-secret"])
    assert redact("x=plain-registered-secret;") == f"x={REDACTED};"


def test_sanitise_caps_length_and_strips_controls():
    out = sanitise("a\x00b\x1b[31m" + "z" * 1000)
    assert out is not None and "\x00" not in out and "\x1b" not in out
    assert len(out) == 500


def test_filter_redacts_records_for_every_handler(caplog):
    register_secrets(["filter-secret-123456"])
    log = get_logger("deferred_broker.test")
    with caplog.at_level(logging.INFO):
        log.info("key is %s", "filter-secret-123456", extra={"detail": "filter-secret-123456"})
    record = caplog.records[-1]
    assert "filter-secret-123456" not in record.getMessage()
    assert record.detail == REDACTED
    line = JsonFormatter().format(record)
    assert "filter-secret-123456" not in line
    assert json.loads(line)["msg"] == f"key is {REDACTED}"


def test_filter_keeps_args_for_formatters_that_read_them():
    register_secrets(["args-secret-abcdef"])
    record = logging.LogRecord(
        "uvicorn.access",
        logging.INFO,
        "",
        0,
        '%s - "%s %s" %d',
        ("1.2.3.4", "GET", "/x?k=args-secret-abcdef", 200),
        None,
    )
    RedactingFilter().filter(record)
    assert isinstance(record.args, tuple) and len(record.args) == 4
    assert record.getMessage() == f'1.2.3.4 - "GET /x?k={REDACTED}" 200'
