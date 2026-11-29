"""F20: an OpenAI refusal keeps its explanation, apart from the output text."""

from __future__ import annotations

from conftest import AUTH, fixture, running

from deferred_broker.providers.base import TurnStatus, Usage
from deferred_broker.providers.fake import FakeProvider
from deferred_broker.providers.openai import parse_response
from deferred_broker.states import JobState

REFUSAL = "I can't help with that request."


def _with_content(content: list[dict]) -> dict:
    data = fixture("openai/get_completed.json")
    (message,) = [item for item in data["output"] if item["type"] == "message"]
    message["content"] = content
    return data


def test_refusal_only():
    # Before the fix: output_text None and the explanation was dropped.
    status = parse_response(_with_content([{"type": "refusal", "refusal": REFUSAL}]))
    assert status.state is JobState.COMPLETED
    assert status.refusal == REFUSAL
    assert status.output_text is None


def test_refusal_next_to_output_text():
    content = [
        {"type": "output_text", "text": "Part one.", "annotations": []},
        {"type": "refusal", "refusal": REFUSAL},
    ]
    status = parse_response(_with_content(content))
    assert status.output_text == "Part one."
    assert status.refusal == REFUSAL


def test_no_refusal():
    assert parse_response(fixture("openai/get_completed.json")).refusal is None


class Refusing(FakeProvider):
    async def fetch(self, vendor_id: str) -> TurnStatus:
        return TurnStatus(
            JobState.COMPLETED,
            "completed",
            usage=Usage(input_tokens=10, output_tokens=5),
            vendor_tier="2h",
            refusal=REFUSAL,
        )


async def test_turn_view_shows_the_refusal(make_settings, clock):
    vendor = Refusing(speed=1, clock=clock)
    async with running(make_settings(), providers={"fake": vendor}, clock=clock) as (
        client,
        app,
    ):
        body = {"provider": "fake", "model": "fake-ok", "input": "hello", "tier": "2h"}
        job = (await client.post("/jobs", json=body, headers=AUTH)).json()
        clock.advance(10_000)
        await app.state.poller.run_once()
        view = (await client.get(f"/jobs/{job['id']}", headers=AUTH)).json()
        (turn,) = view["turns"]
        assert turn["state"] == "completed"
        assert turn["refusal"] == REFUSAL
        assert turn["output_text"] is None
