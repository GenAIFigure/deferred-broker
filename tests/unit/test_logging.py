import json
import logging

import pytest

from deferred_broker.logging import (
    REDACTED,
    JsonFormatter,
    RedactingFilter,
    get_logger,
    redact,
    register_secrets,
    sanitise,
    setup_logging,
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


@pytest.fixture
def restore_loggers():
    names = ["", "uvicorn", "uvicorn.error", "uvicorn.access", "httpx", "httpcore"]
    saved = {
        n: (
            list(logging.getLogger(n).handlers),
            logging.getLogger(n).propagate,
            logging.getLogger(n).level,
        )
        for n in names
    }
    yield
    for n, (handlers, propagate, level) in saved.items():
        logger = logging.getLogger(n)
        logger.handlers, logger.propagate = handlers, propagate
        logger.setLevel(level)


def test_uvicorn_loggers_get_the_json_handler(restore_loggers, capsys):
    # As uvicorn's default config leaves them before it loads the app factory.
    plain = logging.StreamHandler()
    for name in ("uvicorn", "uvicorn.access"):
        logging.getLogger(name).handlers = [plain]
        logging.getLogger(name).propagate = False
    logging.getLogger("uvicorn").setLevel(logging.INFO)
    logging.getLogger("uvicorn.access").setLevel(logging.INFO)
    register_secrets(["uvicorn-secret-abcdef"])

    setup_logging("INFO")

    root_handler = logging.getLogger().handlers[0]
    for name in ("uvicorn", "uvicorn.access"):
        logger = logging.getLogger(name)
        assert logger.handlers == [root_handler]
        assert logger.propagate is False
    assert isinstance(root_handler.formatter, JsonFormatter)
    logging.getLogger("uvicorn.access").info(
        '%s - "%s %s HTTP/%s" %d', "1.2.3.4", "GET", "/x?k=uvicorn-secret-abcdef", "1.1", 200
    )
    logging.getLogger("uvicorn.error").info("Application startup complete.")
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [entry["logger"] for entry in lines] == ["uvicorn.access", "uvicorn.error"]
    assert lines[0]["msg"] == f'1.2.3.4 - "GET /x?k={REDACTED} HTTP/1.1" 200'
