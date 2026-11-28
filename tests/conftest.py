from __future__ import annotations

import json
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi import FastAPI

from deferred_broker.app import create_app
from deferred_broker.config import Settings
from deferred_broker.providers.base import Provider

FIXTURES = Path(__file__).parent / "fixtures"
TOKEN = "test-token-0123456789abcdef"
AUTH = {"Authorization": f"Bearer {TOKEN}"}
START = 1_800_000_000.0  # 2027-01-15, a fixed test instant


def fixture(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text())


class Clock:
    def __init__(self, start: float = START) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


async def public_resolver(host: str, port: int) -> list[str]:
    return ["93.184.216.34"]


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def make_settings(tmp_path: Path) -> Callable[..., Settings]:
    def factory(**env: str) -> Settings:
        base = {
            "BROKER_API_TOKEN": TOKEN,
            "BROKER_DB_PATH": str(tmp_path / "broker.db"),
            "BROKER_FAKE_SPEED": "1",
        }
        base.update(env)
        return Settings.from_env(base)

    return factory


@asynccontextmanager
async def running(
    settings: Settings,
    *,
    providers: dict[str, Provider] | None = None,
    clock: Callable[[], float] | None = None,
    webhook_client: httpx.AsyncClient | None = None,
    resolver: Any = public_resolver,
) -> AsyncIterator[tuple[httpx.AsyncClient, FastAPI]]:
    kwargs: dict[str, Any] = {}
    if clock is not None:
        kwargs["clock"] = clock
    app = create_app(
        settings,
        providers=providers,
        webhook_client=webhook_client,
        resolver=resolver,
        background=False,
        configure_logging=False,
        **kwargs,
    )
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://broker") as client:
            yield client, app
