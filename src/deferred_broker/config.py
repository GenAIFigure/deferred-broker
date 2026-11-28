"""Settings, read from environment variables only."""

from __future__ import annotations

import os
from collections.abc import Mapping

from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator


class Settings(BaseModel):
    """Runtime configuration. Field aliases are the environment variable names."""

    model_config = ConfigDict(populate_by_name=True, extra="ignore", frozen=True)

    api_token: SecretStr = Field(alias="BROKER_API_TOKEN")
    db_path: str = Field(default="broker.db", alias="BROKER_DB_PATH")
    log_level: str = Field(default="INFO", alias="BROKER_LOG_LEVEL")
    max_output_tokens: int = Field(default=4096, ge=1, alias="BROKER_MAX_OUTPUT_TOKENS")
    max_body_bytes: int = Field(default=1024 * 1024, ge=1024, alias="BROKER_MAX_BODY_BYTES")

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
    poll_concurrency: int = Field(default=8, ge=1, alias="BROKER_POLL_CONCURRENCY")
    poll_max_not_found: int = Field(default=5, ge=1, alias="BROKER_POLL_MAX_NOT_FOUND")
    overdue_grace_seconds: float = Field(default=1800.0, ge=0, alias="BROKER_OVERDUE_GRACE_SECONDS")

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

    @field_validator("webhook_allowed_ports", mode="before")
    @classmethod
    def _parse_ports(cls, value: object) -> object:
        if isinstance(value, str):
            parts = [p.strip() for p in value.split(",") if p.strip()]
            return frozenset(int(p) for p in parts) if parts else None
        return value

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
