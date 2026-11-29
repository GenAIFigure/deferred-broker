"""Structured JSON logging with secret redaction, and the vendor message sanitiser."""

from __future__ import annotations

import json
import logging
import re
import sys
import threading
from datetime import UTC, datetime

REDACTED = "[REDACTED]"
MAX_ERROR_CHARS = 500

_PATTERNS = [
    # Header style: Authorization: Bearer x, x-goog-api-key: x, api-key=x
    re.compile(
        r"(?i)\b(authorization|x-goog-api-key|api-key)\b(\"?\s*[:=]\s*\"?)(bearer\s+)?[^\s\"',}]+"
    ),
    re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]{8,}"),
    re.compile(r"\bsk-[A-Za-z0-9_-]{8,}"),
    re.compile(r"\bwhsec_[A-Za-z0-9+/=]{8,}"),
    re.compile(r"\bAIza[0-9A-Za-z_-]{20,}"),
    re.compile(r"\bya29\.[0-9A-Za-z._-]+"),
]
_CONTROL = re.compile(r"[\x00-\x08\x0b-\x1f\x7f]")

_lock = threading.Lock()
_secrets: set[str] = set()


def register_secrets(values: list[str]) -> None:
    """Add exact secret values that must never appear in logs or API output."""
    with _lock:
        _secrets.update(v for v in values if v)


def redact(text: str) -> str:
    with _lock:
        known = sorted(_secrets, key=len, reverse=True)
    for secret in known:
        text = text.replace(secret, REDACTED)
    for pattern in _PATTERNS:
        if pattern.groups >= 2:
            text = pattern.sub(lambda m: f"{m.group(1)}{m.group(2)}{REDACTED}", text)
        else:
            text = pattern.sub(REDACTED, text)
    return text


def sanitise(text: str | None, limit: int = MAX_ERROR_CHARS) -> str | None:
    """Make a vendor or network message safe to store and return."""
    if text is None:
        return None
    clean = _CONTROL.sub(" ", redact(str(text))).strip()
    return clean if len(clean) <= limit else clean[: limit - 3] + "..."


_STANDARD = set(logging.LogRecord("", 0, "", 0, "", None, None).__dict__) | {"message"}


def _redact_arg(value: object) -> object:
    if isinstance(value, str):
        return redact(value)
    text = str(value)
    clean = redact(text)
    return value if clean == text else clean


class RedactingFilter(logging.Filter):
    """Rewrites the record in place so every handler sees redacted text."""

    def filter(self, record: logging.LogRecord) -> bool:
        # Arguments stay separate (some formatters, such as uvicorn's access log, read them).
        if isinstance(record.msg, str):
            record.msg = redact(record.msg)
        if isinstance(record.args, tuple):
            record.args = tuple(_redact_arg(a) for a in record.args)
        elif isinstance(record.args, dict):
            record.args = {k: _redact_arg(v) for k, v in record.args.items()}
        for key, value in list(record.__dict__.items()):
            if key not in _STANDARD and isinstance(value, str):
                setattr(record, key, redact(value))
        return True


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        entry: dict[str, object] = {
            "ts": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        for key, value in record.__dict__.items():
            if key not in _STANDARD and not key.startswith("_"):
                entry[key] = value
        if record.exc_info:
            entry["exc"] = self.formatException(record.exc_info)
        return redact(json.dumps(entry, default=str))


_FILTER = RedactingFilter()
_THIRD_PARTY = ("httpx", "httpcore", "uvicorn", "uvicorn.error", "uvicorn.access", "fastapi")


def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    if _FILTER not in logger.filters:
        logger.addFilter(_FILTER)
    return logger


# uvicorn configures these with plain-text handlers before it loads the app.
_UVICORN_OWN_HANDLERS = ("uvicorn", "uvicorn.access")


def setup_logging(level: str) -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    handler.addFilter(_FILTER)
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level.upper())
    for name in _THIRD_PARTY:
        get_logger(name)
    # Same JSON handler and redaction; no propagation, so no line is written twice.
    for name in _UVICORN_OWN_HANDLERS:
        logger = logging.getLogger(name)
        logger.handlers = [handler]
        logger.propagate = False
    # uvicorn.error has no handler of its own and reaches the JSON handler through "uvicorn".
    error_log = logging.getLogger("uvicorn.error")
    error_log.handlers = []
    error_log.propagate = True
    # httpx logs every request line at INFO; keep it quiet unless debugging.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
