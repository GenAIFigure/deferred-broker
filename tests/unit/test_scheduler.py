"""Per-turn poll scheduling: the dispatcher never waits on one slow fetch."""

import asyncio
import gc
import time
from collections import defaultdict
from collections.abc import Callable

from conftest import AUTH, public_resolver, running

from deferred_broker.app import create_app
from deferred_broker.providers.base import TurnStatus
from deferred_broker.providers.fake import FAKE_USAGE, FakeProvider
from deferred_broker.states import JobState
from deferred_broker.webhooks import capped_growth

IN_PROGRESS = TurnStatus(JobState.IN_PROGRESS, "in_progress")
COMPLETED = TurnStatus(JobState.COMPLETED, "completed", output_text="out", usage=FAKE_USAGE)


class GatedProvider(FakeProvider):
    """Fetches of ``fake-slow`` turns block on ``gate``; every other fetch answers at once.

    A gated turn answers in_progress on its first fetch and completed after that.
    The counters record how many fetches ran at once, in total and per vendor id.
    """

    def __init__(self, clock: Callable[[], float] = time.time, delay: float = 0.0) -> None:
        super().__init__(speed=1, clock=clock)
        self.gate = asyncio.Event()
        self.delay = delay
        self.calls: dict[str, int] = defaultdict(int)
        self.active: dict[str, int] = defaultdict(int)
        self.running = 0
        self.max_running = 0
        self.max_same = 0
        self.cancelled = 0

    def in_flight(self, vendor_id: str) -> bool:
        return self.active[vendor_id] > 0

    async def fetch(self, vendor_id: str) -> TurnStatus:
        self.calls[vendor_id] += 1
        self.active[vendor_id] += 1
        self.running += 1
        self.max_running = max(self.max_running, self.running)
        self.max_same = max(self.max_same, self.active[vendor_id])
        try:
            if ":fake-slow:" in vendor_id:
                if self.calls[vendor_id] == 1:
                    await self.gate.wait()
                    return IN_PROGRESS
                return COMPLETED
            if self.delay:
                await asyncio.sleep(self.delay)
            return COMPLETED
        except asyncio.CancelledError:
            self.cancelled += 1
            raise
        finally:
            self.active[vendor_id] -= 1
            self.running -= 1


async def until(predicate: Callable[[], bool], timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError("condition not reached in time")
        await asyncio.sleep(0.01)


async def submit(client, model: str = "fake-ok", tier: str = "soonest") -> str:
    body = {"provider": "fake", "model": model, "input": "hello", "tier": tier}
    response = await client.post("/jobs", json=body, headers=AUTH)
    assert response.status_code == 202, response.text
    return response.json()["id"]


def state(app, job_id: str) -> JobState:
    return app.state.store.get_job(job_id).state


def vendor_id(app, job_id: str) -> str:
    return app.state.store.latest_turn(job_id).vendor_id


async def stop(task: asyncio.Task[None]) -> None:
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


FAST = {"BROKER_POLL_SCAN_SECONDS": "0.05", "BROKER_POLL_START_SECONDS": "0.05"}


async def test_slow_fetch_does_not_delay_other_jobs(make_settings):
    gated = GatedProvider()
    settings = make_settings(BROKER_POLL_CONCURRENCY="4", **FAST)
    async with running(settings, providers={"fake": gated}, clock=time.time) as (client, app):
        poller = app.state.poller
        loop = asyncio.create_task(poller.run())
        try:
            slow = await submit(client, model="fake-slow")
            await until(lambda: gated.in_flight(vendor_id(app, slow)))
            b = await submit(client)
            await until(lambda: state(app, b) is JobState.COMPLETED)
            # C is submitted after B finished, while A's fetch is still blocked.
            c = await submit(client)
            await until(lambda: state(app, c) is JobState.COMPLETED)
            assert gated.in_flight(vendor_id(app, slow))
            assert gated.calls[vendor_id(app, slow)] == 1
            assert state(app, slow) is JobState.QUEUED
            await until(lambda: poller.in_flight == 1)
            gated.gate.set()
            await until(lambda: state(app, slow) is JobState.COMPLETED)
        finally:
            gated.gate.set()
            await stop(loop)
        assert poller.in_flight == 0


class Hanging(FakeProvider):
    def __init__(self, clock: Callable[[], float]) -> None:
        super().__init__(speed=1, clock=clock)
        self.calls = 0

    async def fetch(self, vendor_id: str) -> TurnStatus:
        self.calls += 1
        await asyncio.Event().wait()
        raise AssertionError("unreachable")


async def test_fetch_time_limit_fires_and_backs_off(make_settings, clock):
    hanging = Hanging(clock)
    settings = make_settings(BROKER_POLL_FETCH_TIMEOUT_SECONDS="0.05")
    async with running(settings, providers={"fake": hanging}, clock=clock) as (client, app):
        job_id = await submit(client)
        store, poller = app.state.store, app.state.poller
        for attempt in (1, 2):
            clock.advance(10_000)
            assert await asyncio.wait_for(poller.run_once(), timeout=5) == 1
            turn = store.latest_turn(job_id)
            assert turn.fetch_failures == attempt
            assert turn.poll_attempts == attempt
            # Backoff like any failed fetch: 5 s start, factor 2, jitter 50 to 100 percent.
            full = capped_growth(5.0, 2.0, attempt, 900.0)
            wait = turn.next_poll_at - clock()
            assert full * 0.5 <= wait <= full
            # Not polled again on the next scan.
            assert await poller.run_once() == 0
        assert hanging.calls == 2
        job = store.get_job(job_id)
        assert "fetch did not finish within 0.05 s" in job.last_error
        assert job.state is JobState.QUEUED


async def test_hanging_vendor_id_cannot_hog_the_only_slot(make_settings):
    class OneHangs(FakeProvider):
        def __init__(self) -> None:
            super().__init__(speed=1)
            self.hung = 0

        async def fetch(self, vendor_id: str) -> TurnStatus:
            if ":fake-slow:" in vendor_id:
                self.hung += 1
                await asyncio.Event().wait()
            return COMPLETED

    provider = OneHangs()
    settings = make_settings(
        BROKER_POLL_CONCURRENCY="1", BROKER_POLL_FETCH_TIMEOUT_SECONDS="0.1", **FAST
    )
    async with running(settings, providers={"fake": provider}, clock=time.time) as (client, app):
        loop = asyncio.create_task(app.state.poller.run())
        try:
            slow = await submit(client, model="fake-slow")
            await until(lambda: provider.hung >= 1)
            others = [await submit(client) for _ in range(3)]
            await until(lambda: all(state(app, j) is JobState.COMPLETED for j in others))
            turn = app.state.store.latest_turn(slow)
            assert turn.state is JobState.QUEUED
            assert turn.fetch_failures >= 1
        finally:
            await stop(loop)


async def test_poke_during_fetch_repolls_without_a_double_fetch(make_settings):
    gated = GatedProvider()
    # A 30 s start means a normal reschedule is 15 s away; only the re-poll flag is fast.
    settings = make_settings(BROKER_POLL_SCAN_SECONDS="0.05", BROKER_POLL_START_SECONDS="30")
    async with running(settings, providers={"fake": gated}, clock=time.time) as (client, app):
        store, poller = app.state.store, app.state.poller
        job_id = await submit(client, model="fake-slow")
        turn = store.latest_turn(job_id)
        store.update_turn(turn.id, next_poll_at=time.time())
        loop = asyncio.create_task(poller.run())
        try:
            await until(lambda: gated.in_flight(turn.vendor_id))
            await poller.poke(turn)
            assert store.get_turn(turn.id).next_poll_at <= time.time()
            # The turn is due, but its fetch is in flight: neither the dispatcher nor a
            # run_once pass may start a second one.
            assert await poller.run_once() == 0
            await asyncio.sleep(0.3)
            assert gated.calls[turn.vendor_id] == 1
            gated.gate.set()
            await until(lambda: state(app, job_id) is JobState.COMPLETED, timeout=3)
            assert gated.calls[turn.vendor_id] == 2
            assert gated.max_same == 1
        finally:
            gated.gate.set()
            await stop(loop)


async def test_concurrency_bound_is_respected(make_settings):
    gated = GatedProvider(delay=0.05)
    settings = make_settings(BROKER_POLL_CONCURRENCY="2", **FAST)
    async with running(settings, providers={"fake": gated}, clock=time.time) as (client, app):
        jobs = [await submit(client) for _ in range(6)]
        poller = app.state.poller
        seen_in_flight: list[int] = []
        loop = asyncio.create_task(poller.run())
        try:
            while not all(state(app, j) is JobState.COMPLETED for j in jobs):
                seen_in_flight.append(poller.in_flight)
                await asyncio.sleep(0.005)
        finally:
            await stop(loop)
        assert gated.max_running == 2
        assert max(seen_in_flight) <= 2


async def test_run_once_respects_the_bound_and_polls_every_due_turn(make_settings, clock):
    gated = GatedProvider(clock=clock, delay=0.02)
    settings = make_settings(BROKER_POLL_CONCURRENCY="2")
    async with running(settings, providers={"fake": gated}, clock=clock) as (client, app):
        jobs = [await submit(client) for _ in range(6)]
        clock.advance(60)
        assert await app.state.poller.run_once() == 6
        assert gated.max_running == 2
        assert all(state(app, j) is JobState.COMPLETED for j in jobs)


async def test_oldest_due_turn_goes_first(make_settings, clock):
    order: list[str] = []

    class Recording(FakeProvider):
        async def fetch(self, vendor_id: str) -> TurnStatus:
            order.append(vendor_id)
            return COMPLETED

    settings = make_settings(BROKER_POLL_CONCURRENCY="1")
    provider = Recording(speed=1, clock=clock)
    async with running(settings, providers={"fake": provider}, clock=clock) as (client, app):
        store = app.state.store
        jobs = [await submit(client) for _ in range(3)]
        # Due times in reverse order of submission.
        for offset, job_id in zip((30, 20, 10), jobs, strict=True):
            store.update_turn(store.latest_turn(job_id).id, next_poll_at=clock() + offset)
        clock.advance(60)
        assert await app.state.poller.run_once() == 3
        assert order == [vendor_id(app, j) for j in reversed(jobs)]


async def test_dispatcher_wakes_at_the_earliest_due_time(make_settings):
    gated = GatedProvider()
    # The scan interval is long; the dispatcher must still start the turn when it is due.
    settings = make_settings(BROKER_POLL_SCAN_SECONDS="5", BROKER_POLL_START_SECONDS="0.4")
    async with running(settings, providers={"fake": gated}, clock=time.time) as (client, app):
        job_id = await submit(client)
        due = app.state.store.latest_turn(job_id).next_poll_at
        assert due > time.time()  # not due at the first scan, 0.2 to 0.4 s later
        loop = asyncio.create_task(app.state.poller.run())
        try:
            await until(lambda: state(app, job_id) is JobState.COMPLETED, timeout=3)
            assert time.time() - due < 1.0
        finally:
            await stop(loop)


async def test_shutdown_cancels_and_awaits_in_flight_fetches(make_settings):
    gated = GatedProvider()
    settings = make_settings(BROKER_POLL_CONCURRENCY="4", **FAST)
    app = create_app(
        settings,
        providers={"fake": gated},
        resolver=public_resolver,
        background=True,
        configure_logging=False,
    )
    loop = asyncio.get_running_loop()
    problems: list[str] = []
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: problems.append(context["message"]))
    try:
        import httpx

        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://broker") as client:
                jobs = [await submit(client, model="fake-slow") for _ in range(2)]
                vendor_ids = [vendor_id(app, j) for j in jobs]
                await until(lambda: all(gated.in_flight(v) for v in vendor_ids))
                tasks = list(app.state.poller._tasks.values())
                assert len(tasks) == 2
        assert all(t.done() and t.cancelled() for t in tasks)
        assert gated.cancelled == 2
        assert app.state.poller.in_flight == 0
        del tasks
        gc.collect()
        await asyncio.sleep(0)
    finally:
        loop.set_exception_handler(previous)
    assert not [p for p in problems if "destroyed" in p or "never retrieved" in p], problems


async def test_aclose_ends_a_run_once_pass_in_flight(make_settings, clock):
    gated = GatedProvider(clock=clock)
    async with running(make_settings(), providers={"fake": gated}, clock=clock) as (client, app):
        job_id = await submit(client, model="fake-slow")
        clock.advance(60)
        poller = app.state.poller
        pass_task = asyncio.create_task(poller.run_once())
        await until(lambda: gated.in_flight(vendor_id(app, job_id)))
        await poller.aclose()
        results = await asyncio.gather(pass_task, return_exceptions=True)
        assert gated.cancelled == 1
        assert poller.in_flight == 0
        # The pass returns normally: its fetch was cancelled from outside, not the pass.
        assert results == [1]
        # Nothing was recorded, so the turn is still due for the next poll.
        assert app.state.store.latest_turn(job_id).next_poll_at <= clock()


async def test_due_turns_excludes_turns_in_flight(make_settings, clock):
    async with running(
        make_settings(), providers={"fake": FakeProvider(1, clock)}, clock=clock
    ) as (
        client,
        app,
    ):
        store = app.state.store
        jobs = [await submit(client) for _ in range(3)]
        ids = [store.latest_turn(j).id for j in jobs]
        for offset, turn_id in enumerate(ids):
            store.update_turn(turn_id, next_poll_at=clock() + offset)
        clock.advance(60)
        assert [t.id for t in store.due_turns(clock(), 10)] == ids
        assert [t.id for t in store.due_turns(clock(), 10, exclude={ids[0]})] == ids[1:]
        assert store.next_due_at(exclude=set(ids)) is None
        assert store.next_due_at(exclude={ids[0]}) == store.get_turn(ids[1]).next_poll_at


async def test_poke_while_the_job_lock_is_held_is_not_leaked(make_settings, clock):
    # The fetch finishes while a cancel or continue holds the job lock: the result is
    # dropped. A poke that came in during the fetch must not stay in _repoll for good,
    # and must still make the turn due now rather than after the normal start delay.
    gated = GatedProvider(clock=clock)
    settings = make_settings(BROKER_POLL_START_SECONDS="30")
    async with running(settings, providers={"fake": gated}, clock=clock) as (client, app):
        store, poller = app.state.store, app.state.poller
        job_id = await submit(client, model="fake-slow")
        turn = store.latest_turn(job_id)
        store.update_turn(turn.id, next_poll_at=clock())
        scan = asyncio.create_task(poller.run_once())
        await until(lambda: gated.in_flight(turn.vendor_id))
        await poller.poke(turn)
        assert turn.id in poller._repoll
        holding, release = asyncio.Event(), asyncio.Event()

        async def hold() -> None:
            async with poller.locks.hold(job_id):
                holding.set()
                await release.wait()

        holder = asyncio.create_task(hold())
        await holding.wait()
        gated.gate.set()
        assert await asyncio.wait_for(scan, timeout=5) == 1
        assert turn.id not in poller._repoll
        assert store.get_turn(turn.id).next_poll_at == clock()  # the poke is honoured
        assert store.get_turn(turn.id).state is JobState.QUEUED  # the result was dropped
        release.set()
        await holder
        # Without a poke the same branch waits the start delay, as before.
        gated.calls.clear()
        gated.gate.clear()
        scan = asyncio.create_task(poller.run_once())
        await until(lambda: gated.in_flight(turn.vendor_id))
        release.clear()
        holding.clear()
        holder = asyncio.create_task(hold())
        await holding.wait()
        gated.gate.set()
        assert await asyncio.wait_for(scan, timeout=5) == 1
        assert store.get_turn(turn.id).next_poll_at == clock() + 30
        assert poller._repoll == set()
        release.set()
        await holder
