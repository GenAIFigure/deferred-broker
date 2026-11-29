import json
import logging
from pathlib import Path
from typing import Any

import pytest
from conftest import AUTH, running

from deferred_broker.app import create_app
from deferred_broker.price_file import PriceFileError
from deferred_broker.providers.base import TurnHandle, TurnRequest, TurnStatus
from deferred_broker.providers.fake import RUN_FOR, FakeProvider
from deferred_broker.states import JobState

EXAMPLE = Path(__file__).resolve().parents[2] / "examples" / "prices.operator.example.json"


class StubProvider:
    """Accepts any model and stays queued; records what was submitted."""

    tiers: tuple[str, ...] = ("soonest", "2h", "8h")
    supports_followups = True
    time_scale = 1.0

    def __init__(self, name: str) -> None:
        self.name = name
        self.requests: list[TurnRequest] = []

    def check_vendor_options(self, options: dict[str, Any]) -> None:
        return None

    async def submit(self, request: TurnRequest) -> TurnHandle:
        self.requests.append(request)
        return TurnHandle(f"stub_{len(self.requests)}", TurnStatus(JobState.QUEUED, "queued"))

    async def fetch(self, vendor_id: str) -> TurnStatus:
        return TurnStatus(JobState.QUEUED, "queued")

    async def cancel(self, vendor_id: str) -> TurnStatus:
        return TurnStatus(JobState.CANCELLED, "cancelled")

    async def continue_(self, previous_vendor_id: str, request: TurnRequest) -> TurnHandle:
        return await self.submit(request)

    async def aclose(self) -> None:
        return None


def price_file(tmp_path: Path, data: dict[str, Any]) -> str:
    path = tmp_path / "operator-prices.json"
    path.write_text(json.dumps(data))
    return str(path)


def new_model(**changes: Any) -> dict[str, Any]:
    entry = {
        "provider": "openai",
        "model": "gpt-new",
        "input_usd_per_mtok": "3.00",
        "cached_input_usd_per_mtok": "0.30",
        "output_usd_per_mtok": "15.00",
        "effective_from": None,
        "effective_until": None,
        "source_url": "https://example.com/pricing",
        "checked_on": "2026-11-29",
    }
    entry.update(changes)
    return entry


async def drive(app, clock, seconds: float = 6 * RUN_FOR, step: float = 30) -> None:
    for _ in range(int(seconds / step)):
        clock.advance(step)
        await app.state.poller.run_once()


def test_startup_refuses_an_invalid_file(make_settings, tmp_path):
    bad = price_file(tmp_path, {"version": "v1", "allowed_models": {"fake": []}})
    with pytest.raises(PriceFileError) as info:
        create_app(make_settings(BROKER_PRICE_FILE=bad), configure_logging=False)
    assert str(info.value).startswith('BROKER_PRICE_FILE: allowed_models["fake"]: must list')
    missing = str(tmp_path / "missing.json")
    with pytest.raises(PriceFileError, match="file not found"):
        create_app(make_settings(BROKER_PRICE_FILE=missing), configure_logging=False)


def test_empty_env_value_means_no_file(make_settings):
    settings = make_settings(BROKER_PRICE_FILE="  ")
    assert settings.price_file is None
    app = create_app(settings, configure_logging=False)
    assert app is not None


async def test_example_file_is_used_and_logged(make_settings, clock, caplog):
    stub = StubProvider("openai")
    settings = make_settings(BROKER_PRICE_FILE=str(EXAMPLE))
    with caplog.at_level(logging.INFO, logger="deferred_broker.app"):
        async with running(settings, providers={"openai": stub}, clock=clock) as (client, app):
            assert app.state.prices.operator_version == "example-2026-11-29"
            body = {"provider": "openai", "model": "gpt-6.3-example", "input": "hi", "tier": "2h"}
            response = await client.post("/jobs", json=body, headers=AUTH)
            assert response.status_code == 202, response.text
    record = next(r for r in caplog.records if r.getMessage() == "prices loaded")
    assert record.operator_price_version == "example-2026-11-29"
    assert record.operator_models_added == 1 and record.tier_models_added == 1
    # No price value reaches the log line.
    assert "3.00" not in json.dumps({k: str(v) for k, v in record.__dict__.items()})


async def test_tier_addition_through_the_api(make_settings, clock, tmp_path):
    path = price_file(
        tmp_path,
        {"version": "v1", "models": [new_model()], "tier_models": {"openai/2h": ["gpt-new"]}},
    )
    stub = StubProvider("openai")
    settings = make_settings(BROKER_PRICE_FILE=path)
    async with running(settings, providers={"openai": stub}, clock=clock) as (client, _):
        body = {"provider": "openai", "model": "gpt-new", "input": "x" * 400, "deadline_hours": 5}
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 202, response.text
        job = response.json()
        assert job["tier"] == "2h"
        assert job["estimated"]["savings_pct"] == 30.0
        assert stub.requests[-1].tier == "2h" and stub.requests[-1].model == "gpt-new"
        # 8h still has its built-in list only.
        body = {"provider": "openai", "model": "gpt-new", "input": "hi", "tier": "8h"}
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 422 and "not available" in response.text

    # Without the file the same model gets soonest only.
    async with running(make_settings(), providers={"openai": stub}, clock=clock) as (client, _):
        body = {"provider": "openai", "model": "gpt-new", "input": "x" * 400, "tier": "2h"}
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 422


async def test_allowed_models_explicit_provider(make_settings, clock, tmp_path):
    path = price_file(tmp_path, {"version": "v1", "allowed_models": {"fake": ["fake-ok"]}})
    providers = {"fake": FakeProvider(speed=1, clock=clock)}
    settings = make_settings(BROKER_PRICE_FILE=path)
    async with running(settings, providers=providers, clock=clock) as (client, _):
        body = {"provider": "fake", "model": "fake-tool", "input": "hi", "tier": "soonest"}
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 422
        assert response.json()["detail"] == (
            "model 'fake-tool' is not allowed for provider fake "
            "(allowed_models in the operator price file)"
        )
        body["model"] = "fake-ok"
        assert (await client.post("/jobs", json=body, headers=AUTH)).status_code == 202


async def test_allowed_models_auto(make_settings, clock, tmp_path):
    path = price_file(tmp_path, {"version": "v1", "allowed_models": {"openai": ["gpt-6.2-sol"]}})
    providers = {"fake": FakeProvider(speed=1, clock=clock), "openai": StubProvider("openai")}
    settings = make_settings(BROKER_PRICE_FILE=path)
    async with running(settings, providers=providers, clock=clock) as (client, _):
        body = {
            "provider": "auto",
            "model": {"openai": "gpt-6.2-astra", "fake": "fake-ok"},
            "input": "hi",
            "deadline_hours": 48,
        }
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 202, response.text
        job = response.json()
        assert job["provider"] == "fake"
        assert "not allowed by the operator price file: openai:gpt-6.2-astra" in job["decision"]

        body["model"] = {"openai": "gpt-6.2-astra"}
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 422
        assert "not allowed for provider openai" in response.json()["detail"]


async def test_auto_with_no_allowed_candidate_left(make_settings, clock, tmp_path):
    path = price_file(
        tmp_path,
        {"version": "v1", "allowed_models": {"openai": ["gpt-6.2-sol"], "fake": ["fake-ok"]}},
    )
    providers = {"fake": FakeProvider(speed=1, clock=clock), "openai": StubProvider("openai")}
    settings = make_settings(BROKER_PRICE_FILE=path)
    async with running(settings, providers=providers, clock=clock) as (client, _):
        body = {
            "provider": "auto",
            "model": {"openai": "gpt-6.2-astra", "fake": "fake-tool"},
            "input": "hi",
            "deadline_hours": 48,
        }
        response = await client.post("/jobs", json=body, headers=AUTH)
        assert response.status_code == 422
        assert response.json()["detail"].startswith("none of the models is allowed: ")


async def test_continue_keeps_working_when_the_model_is_no_longer_allowed(
    make_settings, clock, tmp_path
):
    # Limits apply when a job is accepted; a job accepted earlier can still be continued.
    async with running(
        make_settings(), providers={"fake": FakeProvider(speed=1, clock=clock)}, clock=clock
    ) as (client, app):
        body = {"provider": "fake", "model": "fake-tool", "input": "hi", "tier": "soonest"}
        job = (await client.post("/jobs", json=body, headers=AUTH)).json()
        await drive(app, clock)
        view = (await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()
        assert view["state"] == "requires_action"

    path = price_file(tmp_path, {"version": "v1", "allowed_models": {"fake": ["fake-ok"]}})
    settings = make_settings(BROKER_PRICE_FILE=path)
    providers = {"fake": FakeProvider(speed=1, clock=clock)}
    async with running(settings, providers=providers, clock=clock) as (client, _):
        refused = await client.post("/jobs", json=body, headers=AUTH)
        assert refused.status_code == 422
        result = {"after_turn": 1, "tool_results": [{"call_id": "call_fake_1", "output": "42"}]}
        response = await client.post(f"/jobs/{job['id']}/continue", json=result, headers=AUTH)
        assert response.status_code == 202, response.text
        assert response.json()["state"] == "queued"


async def test_override_prices_the_job_estimate(make_settings, clock, tmp_path):
    override = new_model(
        provider="fake",
        model="fake-ok",
        input_usd_per_mtok="10.00",
        cached_input_usd_per_mtok="1.00",
        output_usd_per_mtok="40.00",
    )
    path = price_file(tmp_path, {"version": "v1", "models": [override]})
    providers = {"fake": FakeProvider(speed=1, clock=clock)}
    body = {"provider": "fake", "model": "fake-ok", "input": "x" * 400, "tier": "soonest"}
    async with running(make_settings(), providers=providers, clock=clock) as (client, _):
        base = (await client.post("/jobs", json=body, headers=AUTH)).json()["estimated"]
    async with running(make_settings(BROKER_PRICE_FILE=path), providers=providers, clock=clock) as (
        client,
        _,
    ):
        priced = (await client.post("/jobs", json=body, headers=AUTH)).json()["estimated"]
    # 100 input tokens and 4096 output tokens: ten times the fake list price.
    assert base["standard_cost_usd"] == "0.016484"
    assert priced["standard_cost_usd"] == "0.164840"
