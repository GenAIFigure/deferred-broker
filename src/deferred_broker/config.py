"""Settings, read from environment variables only."""

from __future__ import annotations

import base64
import binascii
import os
from collections.abc import Mapping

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


def webhook_key(secret: str) -> bytes:
    """HMAC key of a webhook secret: base64 after ``whsec_``, else the raw UTF-8 bytes."""
    if secret.startswith(WHSEC_PREFIX):
        return base64.b64decode(secret[len(WHSEC_PREFIX) :], validate=True)
    return secret.encode()


class Settings(BaseModel):
    """Runtime configuration. Field aliases are the environment variable names."""

    # hide_input_in_errors: a rejected value (a secret, for example) never shows in the error.
    model_config = ConfigDict(
        populate_by_name=True, extra="ignore", frozen=True, hide_input_in_errors=True
    )

    api_token: SecretStr = Field(alias="BROKER_API_TOKEN")
    db_path: str = Field(default="broker.db", alias="BROKER_DB_PATH")
    log_level: str = Field(default="INFO", alias="BROKER_LOG_LEVEL")
    max_output_tokens: int = Field(default=4096, ge=1, alias="BROKER_MAX_OUTPUT_TOKENS")
    max_body_bytes: int = Field(default=1024 * 1024, ge=1024, alias="BROKER_MAX_BODY_BYTES")
    # Operator price file on top of the built-in prices.json; validated in create_app.
    price_file: str | None = Field(default=None, alias="BROKER_PRICE_FILE")

    @field_validator("price_file", mode="before")
    @classmethod
    def _price_file_empty_is_none(cls, value: object) -> object:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    fake_enabled: bool = Field(default=True, alias="BROKER_FAKE_ENABLED")
    fake_speed: float = Field(default=60.0, gt=0, alias="BROKER_FAKE_SPEED")

    openai_api_key: SecretStr | None = Field(default=None, alias="OPENAI_API_KEY")
    openai_webhook_secret: SecretStr | None = Field(default=None, alias="OPENAI_WEBHOOK_SECRET")

    google_project_id: str | None = Field(default=None, alias="GOOGLE_PROJECT_ID")
    google_access_token: SecretStr | None = Field(default=None, alias="GOOGLE_ACCESS_TOKEN")
    google_use_adc: bool = Field(default=False, alias="BROKER_GOOGLE_ADC")

    poll_scan_seconds: float = Field(default=1.0, gt=0, alias="BROKER_POLL_SCAN_SECONDS")
    poll_start_seconds: float = Field(default=5.0, gt=0, alias="BROKER_POLL_START_SECONDS")
    poll_factor: float = Field(default=2.0, ge=1.0, alias="BROKER_POLL_FACTOR")
    poll_cap_seconds: float = Field(default=900.0, gt=0, alias="BROKER_POLL_CAP_SECONDS")
    poll_window_fraction: float = Field(
        default=0.01, ge=0, le=1, alias="BROKER_POLL_WINDOW_FRACTION"
    )
    # Bounded: the due-turn queries bind one SQL variable per turn in flight.
    poll_concurrency: int = Field(default=8, ge=1, le=256, alias="BROKER_POLL_CONCURRENCY")
    poll_max_not_found: int = Field(default=5, ge=1, alias="BROKER_POLL_MAX_NOT_FOUND")
    # 200 failures at the 900 s cap (jittered to 450 to 900 s) is one to two days of polling.
    poll_max_fetch_failures: int = Field(default=200, ge=1, alias="BROKER_POLL_MAX_FETCH_FAILURES")
    # Total time one vendor fetch may take; httpx timeouts apply per read only.
    poll_fetch_timeout_seconds: float = Field(
        default=90.0, gt=0, le=3600, allow_inf_nan=False, alias="BROKER_POLL_FETCH_TIMEOUT_SECONDS"
    )
    overdue_grace_seconds: float = Field(default=1800.0, ge=0, alias="BROKER_OVERDUE_GRACE_SECONDS")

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

    webhook_secret: SecretStr | None = Field(default=None, alias="BROKER_WEBHOOK_SECRET")
    webhook_include_output: bool = Field(default=False, alias="BROKER_WEBHOOK_INCLUDE_OUTPUT")
    webhook_allow_http: bool = Field(default=False, alias="BROKER_WEBHOOK_ALLOW_HTTP")
    webhook_allow_private: bool = Field(default=False, alias="BROKER_WEBHOOK_ALLOW_PRIVATE")
    webhook_allowed_ports: frozenset[int] | None = Field(
        default=None, alias="BROKER_WEBHOOK_ALLOWED_PORTS"
    )
    webhook_timeout_seconds: float = Field(
        default=5.0, gt=0, alias="BROKER_WEBHOOK_TIMEOUT_SECONDS"
    )
    webhook_concurrency: int = Field(default=4, ge=1, alias="BROKER_WEBHOOK_CONCURRENCY")
    webhook_max_attempts: int = Field(default=8, ge=1, alias="BROKER_WEBHOOK_MAX_ATTEMPTS")
    webhook_max_age_seconds: float = Field(
        default=86400.0, gt=0, alias="BROKER_WEBHOOK_MAX_AGE_SECONDS"
    )
    webhook_backoff_start_seconds: float = Field(
        default=5.0, gt=0, alias="BROKER_WEBHOOK_BACKOFF_START_SECONDS"
    )
    webhook_backoff_cap_seconds: float = Field(
        default=3600.0, gt=0, alias="BROKER_WEBHOOK_BACKOFF_CAP_SECONDS"
    )

    @field_validator("api_token")
    @classmethod
    def _token_length(cls, value: SecretStr) -> SecretStr:
        if len(value.get_secret_value()) < 16:
            raise ValueError("BROKER_API_TOKEN must be at least 16 characters")
        return value

    @field_validator("webhook_secret", "openai_webhook_secret")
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
        "webhook_secret",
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
            self.webhook_secret,
        ]
        return [s.get_secret_value() for s in secrets if s is not None]

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> Settings:
        env = os.environ if environ is None else environ
        return cls.model_validate(dict(env))
