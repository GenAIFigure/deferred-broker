"""Settings, read from environment variables only."""

from __future__ import annotations

import base64
import binascii
import json
import os
import re
import string
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any
from urllib.parse import unquote, urlsplit

import httpx
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    ValidationInfo,
    field_validator,
    model_validator,
)

WHSEC_PREFIX = "whsec_"
ENDPOINTS_VAR = "BROKER_WEBHOOK_ENDPOINTS"
# The largest integer SQLite stores. An integer setting above it would start and then
# fail every write that binds it (BROKER_MAX_OUTPUT_TOKENS is stored with each turn).
SQLITE_MAX_INTEGER = 2**63 - 1
# Limits of the endpoint registry. Key sizes follow Standard Webhooks ("between 24 bytes
# and 64 bytes"); several keys per endpoint exist for rotation only.
MAX_WEBHOOK_ENDPOINTS = 64
MAX_KEYS_PER_ENDPOINT = 4
MIN_KEY_BYTES = 24
MAX_KEY_BYTES = 64
_TRUSTED_HOST = re.compile(
    r"(\*\.)?[a-z0-9]([a-z0-9-]*[a-z0-9])?(\.[a-z0-9]([a-z0-9-]*[a-z0-9])?)*"
)


def webhook_key(secret: str) -> bytes:
    """HMAC key of a webhook secret: base64 after ``whsec_``, else the raw UTF-8 bytes."""
    if secret.startswith(WHSEC_PREFIX):
        return base64.b64decode(secret[len(WHSEC_PREFIX) :], validate=True)
    return secret.encode()


@dataclass(frozen=True)
class WebhookEndpoint:
    """One operator-registered receiver: a URL prefix and the keys that sign for it.

    Every key signs each delivery (space-separated ``v1,`` signatures), so a receiver
    can move to a new key while the old one is still listed.
    """

    prefix: str
    keys: tuple[SecretStr, ...]


# A percent-encoded "/" or "\\" in any case. A receiver or proxy may decode one into a
# path separator, so a URL holding one is never matched to an endpoint.
ENCODED_SEPARATOR = re.compile(r"%(2f|5c)", re.IGNORECASE)
# Characters RFC 3986 (section 3.3) allows literally in a path segment: unreserved,
# sub-delims, ":" and "@". A receiver decodes a path once before routing, so a byte
# with two accepted spellings ("/%61pp" and "/app", "/%5B" and "/[") would reach one
# route while the broker compared two different paths, and an event queued under one
# registration could reach another receiver. Each byte therefore has one accepted
# spelling: these characters literally, every other byte percent-encoded, the hex
# digits in either case (compared case-insensitively, RFC 3986 section 6.2.2.1).
PATH_LITERALS = frozenset(string.ascii_letters + string.digits + "-._~!$&'()*+,;=:@")
_HEX_DIGITS = frozenset(string.hexdigits)
_ESCAPE = re.compile(r"%[0-9a-fA-F]{2}")


def path_problem(path: str) -> str | None:
    """Why ``path`` (without query or fragment) is refused, or None.

    Refused: a literal character other than ``/`` and ``PATH_LITERALS`` (brackets,
    spaces, non-ASCII and the like; percent-encode it), a percent-encoding of one of
    ``PATH_LITERALS`` (write it literally), an encoded slash or backslash, a ``%``
    that does not start a percent-encoding, and an empty segment (``//``, which a
    proxy may merge into one slash). The text names one character, never the path.
    """
    if "//" in path:
        return "must not contain an empty path segment (//)"
    i = 0
    while i < len(path):
        char = path[i]
        if char == "%":
            digits = path[i + 1 : i + 3]
            if len(digits) < 2 or not set(digits) <= _HEX_DIGITS:
                return "must not contain a % that does not start a percent-encoding (%XX)"
            decoded = chr(int(digits, 16))
            if decoded in "/\\":
                return "must not contain an encoded slash or backslash (%2F, %5C) in its path"
            if decoded in PATH_LITERALS:
                return (
                    "must not percent-encode a character that may appear literally in its "
                    "path (a letter, a digit, - . _ ~ ! $ & ' ( ) * + , ; = : or @); write "
                    "it unencoded"
                )
            i += 3
            continue
        if char != "/" and char not in PATH_LITERALS:
            shown = repr(char) if char.isprintable() and char.isascii() else f"U+{ord(char):04X}"
            return (
                f"must not contain {shown} unencoded in its path; percent-encode it "
                "(RFC 3986 section 3.3)"
            )
        i += 1
    return None


def shown_prefix(prefix: str) -> str:
    """``prefix`` quoted for an error message: scheme, host, port and path only.

    Userinfo, query and fragment are left out, so a prefix that is refused for holding
    credentials never prints them. Plain string surgery that cannot fail, also on a
    prefix that does not parse; cut to 200 characters.
    """
    rest = prefix.split("#", 1)[0].split("?", 1)[0]
    scheme, sep, after = rest.partition("://")
    if sep:
        authority, slash, path = after.partition("/")
        rest = f"{scheme}://{authority.rsplit('@', 1)[-1]}{slash}{path}"
    return repr(rest[:200])


def _dot_segment(segment: str) -> bool:
    return unquote(segment) in (".", "..")


def url_match_key(url: str) -> tuple[str, str, int, tuple[str, ...]] | None:
    """Scheme, host, effective port and path segments of ``url`` as httpx sends it.

    None for a URL that httpx cannot parse, whose path holds a dot segment, or whose
    path as written or as httpx sends it does not spell every byte in its one accepted
    form (``path_problem``), so such a URL never matches a registered endpoint: the
    path matched must be the path the receiver serves. The hex digits of
    percent-encodings are compared in upper case, as a receiver decodes ``%c3%a9`` and
    ``%C3%A9`` alike.
    """
    try:
        parsed = httpx.URL(url)
    except (httpx.InvalidURL, TypeError):
        return None
    scheme = parsed.scheme.lower()
    host = parsed.host.lower().rstrip(".")
    if scheme not in ("http", "https") or not host:
        return None
    port = parsed.port or (443 if scheme == "https" else 80)
    path = parsed.raw_path.decode("ascii").split("?", 1)[0]
    try:
        written = urlsplit(url).path
    except ValueError:
        return None
    if path_problem(written) is not None or path_problem(path) is not None:
        return None
    path = _ESCAPE.sub(lambda m: m.group().upper(), path)
    segments = tuple(path.rstrip("/").split("/")[1:])
    if any(_dot_segment(s) for s in segments):
        return None
    return scheme, host, port, segments


def endpoint_for(url: str, endpoints: tuple[WebhookEndpoint, ...]) -> WebhookEndpoint | None:
    """The registered endpoint whose prefix covers ``url``; the longest prefix wins.

    A prefix covers a URL with the same scheme, host and port whose path starts with
    the prefix path at a segment boundary: ``/broker`` covers ``/broker`` and
    ``/broker/x`` but not ``/brokerx``. The query string is not compared.
    """
    target = url_match_key(url)
    if target is None:
        return None
    best: WebhookEndpoint | None = None
    best_len = -1
    for endpoint in endpoints:
        key = url_match_key(endpoint.prefix)
        if key is None or key[:3] != target[:3]:
            continue
        segments = key[3]
        if target[3][: len(segments)] == segments and len(segments) > best_len:
            best, best_len = endpoint, len(segments)
    return best


def registered_endpoint(
    prefix: str, endpoints: tuple[WebhookEndpoint, ...]
) -> WebhookEndpoint | None:
    """The registration a job was submitted under, found by its recorded ``prefix``.

    Compared as ``endpoint_for`` compares (scheme, host, effective port and path
    segments), so a rotation that keeps the prefix but respells it (case of the host,
    a default port, a trailing slash) still finds it. Startup refuses two prefixes
    that compare equal, so at most one registration matches. None when the operator
    removed it: its keys, and the permission to send there, are gone.
    """
    wanted = url_match_key(prefix)
    if wanted is None:
        return None
    for endpoint in endpoints:
        if url_match_key(endpoint.prefix) == wanted:
            return endpoint
    return None


def _parse_endpoints(value: str) -> tuple[WebhookEndpoint, ...]:
    """Parse the registry JSON. Messages name prefixes and positions, never keys."""

    def no_duplicates(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for name, item in pairs:
            if name in result:
                raise ValueError(f"{ENDPOINTS_VAR} lists the prefix {shown_prefix(name)} twice")
            result[name] = item
        return result

    try:
        raw = json.loads(value, object_pairs_hook=no_duplicates)
    except json.JSONDecodeError:
        raise ValueError(
            f"{ENDPOINTS_VAR} must be a JSON object mapping an endpoint URL prefix "
            "to a whsec_ key or a list of whsec_ keys"
        ) from None
    if not isinstance(raw, dict):
        raise ValueError(f"{ENDPOINTS_VAR} must be a JSON object")
    if len(raw) > MAX_WEBHOOK_ENDPOINTS:
        raise ValueError(f"{ENDPOINTS_VAR} holds more than {MAX_WEBHOOK_ENDPOINTS} endpoints")
    endpoints: list[WebhookEndpoint] = []
    for prefix, keys in raw.items():
        shown = shown_prefix(prefix)
        listed = [keys] if isinstance(keys, str) else keys
        if (
            not isinstance(listed, list)
            or not 1 <= len(listed) <= MAX_KEYS_PER_ENDPOINT
            or not all(isinstance(k, str) for k in listed)
        ):
            raise ValueError(
                f"{ENDPOINTS_VAR}: the endpoint {shown} needs a key string or a list of "
                f"1 to {MAX_KEYS_PER_ENDPOINT} key strings"
            )
        for position, key in enumerate(listed, 1):
            if not key.startswith(WHSEC_PREFIX):
                raise ValueError(
                    f"{ENDPOINTS_VAR}: key {position} of {shown} must start with whsec_"
                )
            try:
                decoded = webhook_key(key)
            except (binascii.Error, ValueError):
                raise ValueError(
                    f"{ENDPOINTS_VAR}: key {position} of {shown} is not valid base64 after whsec_"
                ) from None
            if not MIN_KEY_BYTES <= len(decoded) <= MAX_KEY_BYTES:
                raise ValueError(
                    f"{ENDPOINTS_VAR}: key {position} of {shown} must hold "
                    f"{MIN_KEY_BYTES} to {MAX_KEY_BYTES} bytes"
                )
        endpoints.append(WebhookEndpoint(prefix, tuple(SecretStr(k) for k in listed)))
    return tuple(endpoints)


class Settings(BaseModel):
    """Runtime configuration. Field aliases are the environment variable names."""

    # hide_input_in_errors: a rejected value (a secret, for example) never shows in the error.
    model_config = ConfigDict(
        populate_by_name=True, extra="ignore", frozen=True, hide_input_in_errors=True
    )

    api_token: SecretStr = Field(alias="BROKER_API_TOKEN")
    db_path: str = Field(default="broker.db", alias="BROKER_DB_PATH")

    @field_validator("db_path")
    @classmethod
    def _db_path_not_blank(cls, value: str) -> str:
        # A blank path would only fail when the database is opened, as a traceback.
        if not value.strip():
            raise ValueError("BROKER_DB_PATH must not be blank; leave it unset for broker.db")
        return value

    log_level: str = Field(default="INFO", alias="BROKER_LOG_LEVEL")
    max_output_tokens: int = Field(
        default=4096, ge=1, le=SQLITE_MAX_INTEGER, alias="BROKER_MAX_OUTPUT_TOKENS"
    )
    max_body_bytes: int = Field(
        default=1024 * 1024, ge=1024, le=SQLITE_MAX_INTEGER, alias="BROKER_MAX_BODY_BYTES"
    )
    # Operator price file on top of the built-in prices.json; validated in create_app.
    price_file: str | None = Field(default=None, alias="BROKER_PRICE_FILE")

    @field_validator("price_file", mode="before")
    @classmethod
    def _price_file_empty_is_none(cls, value: object) -> object:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    fake_enabled: bool = Field(default=True, alias="BROKER_FAKE_ENABLED")
    fake_speed: float = Field(default=60.0, gt=0, allow_inf_nan=False, alias="BROKER_FAKE_SPEED")

    openai_api_key: SecretStr | None = Field(default=None, alias="OPENAI_API_KEY")
    openai_webhook_secret: SecretStr | None = Field(default=None, alias="OPENAI_WEBHOOK_SECRET")

    google_project_id: str | None = Field(default=None, alias="GOOGLE_PROJECT_ID")
    google_access_token: SecretStr | None = Field(default=None, alias="GOOGLE_ACCESS_TOKEN")
    google_use_adc: bool = Field(default=False, alias="BROKER_GOOGLE_ADC")

    poll_scan_seconds: float = Field(
        default=1.0, gt=0, allow_inf_nan=False, alias="BROKER_POLL_SCAN_SECONDS"
    )
    poll_start_seconds: float = Field(
        default=5.0, gt=0, allow_inf_nan=False, alias="BROKER_POLL_START_SECONDS"
    )
    poll_factor: float = Field(default=2.0, ge=1.0, allow_inf_nan=False, alias="BROKER_POLL_FACTOR")
    poll_cap_seconds: float = Field(
        default=900.0, gt=0, allow_inf_nan=False, alias="BROKER_POLL_CAP_SECONDS"
    )
    poll_window_fraction: float = Field(
        default=0.01, ge=0, le=1, allow_inf_nan=False, alias="BROKER_POLL_WINDOW_FRACTION"
    )
    # Bounded: the due-turn queries bind one SQL variable per turn in flight.
    poll_concurrency: int = Field(default=8, ge=1, le=256, alias="BROKER_POLL_CONCURRENCY")
    poll_max_not_found: int = Field(
        default=5, ge=1, le=SQLITE_MAX_INTEGER, alias="BROKER_POLL_MAX_NOT_FOUND"
    )
    # 200 failures at the 900 s cap (jittered to 450 to 900 s) is one to two days of polling.
    poll_max_fetch_failures: int = Field(
        default=200, ge=1, le=SQLITE_MAX_INTEGER, alias="BROKER_POLL_MAX_FETCH_FAILURES"
    )
    # Largest vendor answer the broker reads (after content decoding); a larger one is
    # refused without being buffered or parsed. 64 KiB to 256 MiB, default 16 MiB.
    vendor_max_response_bytes: int = Field(
        default=16 * 1024 * 1024,
        ge=64 * 1024,
        le=256 * 1024 * 1024,
        alias="BROKER_VENDOR_MAX_RESPONSE_BYTES",
    )
    # Total time one vendor fetch may take; httpx timeouts apply per read only.
    poll_fetch_timeout_seconds: float = Field(
        default=90.0, gt=0, le=3600, allow_inf_nan=False, alias="BROKER_POLL_FETCH_TIMEOUT_SECONDS"
    )
    overdue_grace_seconds: float = Field(
        default=1800.0, ge=0, allow_inf_nan=False, alias="BROKER_OVERDUE_GRACE_SECONDS"
    )

    # Retention of finished jobs. Unset means off: nothing is ever purged.
    retention_days: float | None = Field(
        default=None, gt=0, allow_inf_nan=False, alias="BROKER_RETENTION_DAYS"
    )
    purge_interval_seconds: float = Field(
        default=3600.0, ge=60, allow_inf_nan=False, alias="BROKER_PURGE_INTERVAL_SECONDS"
    )
    # One batch runs synchronously on the event loop, so its size bounds the stall.
    purge_batch: int = Field(default=500, ge=1, le=2000, alias="BROKER_PURGE_BATCH")

    @field_validator("retention_days", mode="before")
    @classmethod
    def _retention_empty_is_off(cls, value: object) -> object:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @model_validator(mode="after")
    def _retention_outlasts_webhooks(self) -> Settings:
        # A finished job's webhook must be able to finish its retries before the purge.
        if self.retention_days is not None:
            minimum = self.webhook_max_age_seconds / 86400 + 1
            if self.retention_days < minimum:
                raise ValueError(
                    "BROKER_RETENTION_DAYS must be at least BROKER_WEBHOOK_MAX_AGE_SECONDS "
                    f"in days plus one day ({minimum:g} days with the current setting)"
                )
        return self

    # Outbound receivers, one key set each (Standard Webhooks: a key per endpoint).
    webhook_endpoints: tuple[WebhookEndpoint, ...] = Field(
        default=(), alias="BROKER_WEBHOOK_ENDPOINTS"
    )
    webhook_include_output: bool = Field(default=False, alias="BROKER_WEBHOOK_INCLUDE_OUTPUT")
    webhook_allow_http: bool = Field(default=False, alias="BROKER_WEBHOOK_ALLOW_HTTP")
    webhook_allow_private: bool = Field(default=False, alias="BROKER_WEBHOOK_ALLOW_PRIVATE")
    webhook_allowed_ports: frozenset[int] | None = Field(
        default=None, alias="BROKER_WEBHOOK_ALLOWED_PORTS"
    )
    webhook_timeout_seconds: float = Field(
        default=5.0, gt=0, allow_inf_nan=False, alias="BROKER_WEBHOOK_TIMEOUT_SECONDS"
    )
    webhook_concurrency: int = Field(
        default=4, ge=1, le=SQLITE_MAX_INTEGER, alias="BROKER_WEBHOOK_CONCURRENCY"
    )
    webhook_max_attempts: int = Field(
        default=8, ge=1, le=SQLITE_MAX_INTEGER, alias="BROKER_WEBHOOK_MAX_ATTEMPTS"
    )
    webhook_max_age_seconds: float = Field(
        default=86400.0, gt=0, allow_inf_nan=False, alias="BROKER_WEBHOOK_MAX_AGE_SECONDS"
    )
    webhook_backoff_start_seconds: float = Field(
        default=5.0, gt=0, allow_inf_nan=False, alias="BROKER_WEBHOOK_BACKOFF_START_SECONDS"
    )
    webhook_backoff_cap_seconds: float = Field(
        default=3600.0, gt=0, allow_inf_nan=False, alias="BROKER_WEBHOOK_BACKOFF_CAP_SECONDS"
    )
    # Submit-time DNS of a webhook host: a deadline per lookup and a cap on lookups in
    # flight, so a slow resolver can neither hold a request nor fill the thread pool.
    webhook_dns_timeout_seconds: float = Field(
        default=5.0, gt=0, le=60, allow_inf_nan=False, alias="BROKER_WEBHOOK_DNS_TIMEOUT_SECONDS"
    )
    webhook_dns_concurrency: int = Field(
        default=8, ge=1, le=64, alias="BROKER_WEBHOOK_DNS_CONCURRENCY"
    )
    # Total time a client may take to send a request body.
    body_read_timeout_seconds: float = Field(
        default=30.0, gt=0, le=600, allow_inf_nan=False, alias="BROKER_BODY_READ_TIMEOUT_SECONDS"
    )
    # Host header allowlist. Unset allows every host; a proxy in front should enforce it.
    trusted_hosts: tuple[str, ...] | None = Field(default=None, alias="BROKER_TRUSTED_HOSTS")

    @model_validator(mode="before")
    @classmethod
    def _old_webhook_secret_refused(cls, data: object) -> object:
        # No silent fallback: one shared key would sign for every receiver again.
        if isinstance(data, Mapping):
            old = data.get("BROKER_WEBHOOK_SECRET")
            if isinstance(old, str) and old.strip():
                raise ValueError(
                    "BROKER_WEBHOOK_SECRET is no longer used: register each webhook receiver "
                    f"with its own key in {ENDPOINTS_VAR}, a JSON object such as "
                    '{"https://hooks.example.com/broker": "whsec_..."}, and unset '
                    "BROKER_WEBHOOK_SECRET"
                )
        return data

    @field_validator("webhook_endpoints", mode="before")
    @classmethod
    def _parse_webhook_endpoints(cls, value: object) -> object:
        if isinstance(value, str):
            return _parse_endpoints(value) if value.strip() else ()
        return value

    @model_validator(mode="after")
    def _webhook_endpoints_valid(self) -> Settings:
        # Imported here: ssrf imports this module.
        from deferred_broker.ssrf import WebhookURLError, check_shape

        seen_prefixes: dict[tuple[str, str, int, tuple[str, ...]], str] = {}
        seen_keys: set[bytes] = set()
        for endpoint in self.webhook_endpoints:
            prefix = endpoint.prefix
            shown = shown_prefix(prefix)
            try:
                check_shape(prefix, self)
            except WebhookURLError as exc:
                raise ValueError(f"{ENDPOINTS_VAR}: the prefix {shown} is refused: {exc}") from None
            parts = httpx.URL(prefix)
            if parts.query or parts.fragment or "?" in prefix or "#" in prefix:
                raise ValueError(
                    f"{ENDPOINTS_VAR}: the prefix {shown} must not have a query or fragment"
                )
            key = url_match_key(prefix)
            if key is None:
                raise ValueError(
                    f"{ENDPOINTS_VAR}: the prefix {shown} must be an absolute URL without "
                    "dot segments"
                )
            if key in seen_prefixes:
                raise ValueError(
                    f"{ENDPOINTS_VAR}: the prefixes {seen_prefixes[key]} and {shown} "
                    "are the same endpoint"
                )
            seen_prefixes[key] = shown
            for secret in endpoint.keys:
                raw = webhook_key(secret.get_secret_value())
                if raw in seen_keys:
                    # A key shared by two receivers lets either forge for the other.
                    raise ValueError(
                        f"{ENDPOINTS_VAR}: a key of {shown} is also listed for another "
                        "endpoint or twice for this one; every endpoint needs its own keys"
                    )
                seen_keys.add(raw)
        return self

    @field_validator("trusted_hosts", mode="before")
    @classmethod
    def _parse_trusted_hosts(cls, value: object) -> object:
        if isinstance(value, str):
            hosts = tuple(h.strip().lower() for h in value.split(",") if h.strip())
            if not all(_TRUSTED_HOST.fullmatch(h) for h in hosts):
                raise ValueError(
                    "BROKER_TRUSTED_HOSTS must be comma-separated host names or *.domain "
                    "patterns, without scheme, port or path"
                )
            return hosts or None
        return value

    @field_validator("api_token")
    @classmethod
    def _token_length(cls, value: SecretStr) -> SecretStr:
        if len(value.get_secret_value()) < 16:
            raise ValueError("BROKER_API_TOKEN must be at least 16 characters")
        return value

    @field_validator("openai_webhook_secret")
    @classmethod
    def _webhook_secret_decodes(
        cls, value: SecretStr | None, info: ValidationInfo
    ) -> SecretStr | None:
        # Checked at startup so signing and verifying can never fail later on a bad key.
        # The value stays out of the message.
        if value is None or not value.get_secret_value().startswith(WHSEC_PREFIX):
            return value
        name = cls.model_fields[str(info.field_name)].alias
        try:
            key = webhook_key(value.get_secret_value())
        except (binascii.Error, ValueError):
            raise ValueError(
                f"{name} starts with whsec_ but the rest is not valid base64"
            ) from None
        if not key:
            raise ValueError(f"{name} starts with whsec_ but holds no key bytes")
        return value

    @field_validator("webhook_allowed_ports", mode="before")
    @classmethod
    def _parse_ports(cls, value: object) -> object:
        if isinstance(value, str):
            parts = [p.strip() for p in value.split(",") if p.strip()]
            if not all(p.isdigit() and 1 <= int(p) <= 65535 for p in parts):
                # The value stays out of the message, like every configuration error.
                raise ValueError(
                    "BROKER_WEBHOOK_ALLOWED_PORTS must be comma-separated ports from 1 to 65535"
                )
            return frozenset(int(p) for p in parts) if parts else None
        return value

    @field_validator("log_level")
    @classmethod
    def _known_log_level(cls, value: str) -> str:
        level = value.strip().upper()
        if level not in ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"):
            raise ValueError("BROKER_LOG_LEVEL must be DEBUG, INFO, WARNING, ERROR or CRITICAL")
        return level

    @field_validator(
        "openai_api_key",
        "openai_webhook_secret",
        "google_access_token",
        "google_project_id",
        mode="before",
    )
    @classmethod
    def _empty_is_none(cls, value: object) -> object:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @property
    def openai_enabled(self) -> bool:
        return self.openai_api_key is not None

    @property
    def google_enabled(self) -> bool:
        has_route = self.google_access_token is not None or self.google_use_adc
        return self.google_project_id is not None and has_route

    def secret_values(self) -> list[str]:
        """Every configured secret, for log redaction and sanitising."""
        secrets = [
            self.api_token,
            self.openai_api_key,
            self.openai_webhook_secret,
            self.google_access_token,
            *(key for endpoint in self.webhook_endpoints for key in endpoint.keys),
        ]
        return [s.get_secret_value() for s in secrets if s is not None]

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> Settings:
        env = os.environ if environ is None else environ
        return cls.model_validate(dict(env))
