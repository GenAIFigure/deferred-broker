import pytest
from conftest import Clock

from deferred_broker.providers.base import ProviderError, ToolResult, TurnRequest
from deferred_broker.providers.fake import FAKE_TOOL_CALL, FAKE_USAGE, RUN_FOR, FakeProvider
from deferred_broker.states import JobState


def req(model: str, tier: str = "2h", **kw) -> TurnRequest:
    return TurnRequest(model=model, tier=tier, input="hi", **kw)


async def test_ok_runs_queued_in_progress_completed():
    clock = Clock()
    fake = FakeProvider(speed=1, clock=clock)
    handle = await fake.submit(req("fake-ok"))
    assert handle.status.state is JobState.QUEUED
    assert (await fake.fetch(handle.vendor_id)).state is JobState.QUEUED
    clock.advance(61)
    assert (await fake.fetch(handle.vendor_id)).state is JobState.IN_PROGRESS
    clock.advance(RUN_FOR)
    done = await fake.fetch(handle.vendor_id)
    assert done.state is JobState.COMPLETED
    assert done.usage == FAKE_USAGE
    assert done.output_text == "fake output"


@pytest.mark.parametrize(
    ("model", "state"),
    [
        ("fake-fail", JobState.FAILED),
        ("fake-incomplete", JobState.INCOMPLETE),
        ("fake-tool", JobState.REQUIRES_ACTION),
        ("fake-cancel-race", JobState.COMPLETED),
    ],
)
async def test_scripted_outcomes(model, state):
    clock = Clock()
    fake = FakeProvider(speed=1, clock=clock)
    handle = await fake.submit(req(model))
    clock.advance(RUN_FOR + 1)
    assert (await fake.fetch(handle.vendor_id)).state is state


async def test_tool_flow_completes_after_tool_results():
    clock = Clock()
    fake = FakeProvider(speed=1, clock=clock)
    first = await fake.submit(req("fake-tool"))
    clock.advance(RUN_FOR + 1)
    status = await fake.fetch(first.vendor_id)
    assert status.tool_calls == (FAKE_TOOL_CALL,)
    follow = await fake.continue_(
        first.vendor_id,
        TurnRequest(model="fake-tool", tier="2h", tool_results=(ToolResult("call_fake_1", "42"),)),
    )
    clock.advance(RUN_FOR + 1)
    assert (await fake.fetch(follow.vendor_id)).state is JobState.COMPLETED


async def test_expire_and_slow_follow_the_window():
    clock = Clock()
    fake = FakeProvider(speed=1, clock=clock)
    expire = await fake.submit(req("fake-expire", "2h"))
    slow = await fake.submit(req("fake-slow", "2h"))
    clock.advance(2 * 3600)
    assert (await fake.fetch(expire.vendor_id)).state is JobState.IN_PROGRESS
    assert (await fake.fetch(slow.vendor_id)).state is JobState.IN_PROGRESS
    clock.advance(3600)
    assert (await fake.fetch(expire.vendor_id)).state is JobState.FAILED
    assert (await fake.fetch(slow.vendor_id)).state is JobState.COMPLETED


async def test_speed_scales_time():
    clock = Clock()
    fake = FakeProvider(speed=3600, clock=clock)
    handle = await fake.submit(req("fake-ok"))
    clock.advance(1)
    assert (await fake.fetch(handle.vendor_id)).state is JobState.COMPLETED


async def test_state_derives_from_id_across_instances():
    clock = Clock()
    handle = await FakeProvider(speed=1, clock=clock).submit(req("fake-ok"))
    clock.advance(RUN_FOR + 1)
    other = FakeProvider(speed=1, clock=clock)
    assert (await other.fetch(handle.vendor_id)).state is JobState.COMPLETED


async def test_cancel_and_cancel_race():
    clock = Clock()
    fake = FakeProvider(speed=1, clock=clock)
    ok = await fake.submit(req("fake-ok"))
    assert (await fake.cancel(ok.vendor_id)).state is JobState.CANCELLED
    assert (await fake.fetch(ok.vendor_id)).state is JobState.CANCELLED
    race = await fake.submit(req("fake-cancel-race"))
    assert (await fake.cancel(race.vendor_id)).state is JobState.COMPLETED


async def test_cancel_after_final_is_refused():
    clock = Clock()
    fake = FakeProvider(speed=1, clock=clock)
    handle = await fake.submit(req("fake-ok"))
    clock.advance(RUN_FOR + 1)
    with pytest.raises(ProviderError) as info:
        await fake.cancel(handle.vendor_id)
    assert info.value.status_code == 409


async def test_unknown_model_rejected():
    with pytest.raises(ProviderError):
        await FakeProvider().submit(req("fake-unknown"))
