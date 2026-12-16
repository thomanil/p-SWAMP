"""Client runs read by a run host, and relayed to the server's pages: both ends in one process,
over the in-memory transport, as the server runs them when it has no broker."""

from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest
from support import AsyncListSource, ListSource, NumberResult, TickingSource, at
from test_pipeline import FrameCounter, Unanswered, until

from pswamp_core.command_routing import CommandRefused, NoReceiver
from pswamp_core.host import serve_hosts
from pswamp_core.keys import StreamKey
from pswamp_core.pipeline import Pipeline, PipelineRegistry, PipelineRun, start_live_runs
from pswamp_core.run_workers import NoRunHost, RemoteRun, RunHost, RunHosts
from pswamp_core.sources import SourceSet
from pswamp_core.transport import InMemoryTransport
from pswamp_core.util.tasks import cancel_and_wait
from pswamp_core.util.time import utcnow
from pswamp_models.common import ErrorEvent, PipelineClosed, RunGone, RunHostAlive, RunOpen
from pswamp_models.player import (
    PauseCommand,
    PlayCommand,
    SeekCommand,
    SpeedCommand,
    StepCommand,
    SwitchSourceCommand,
)

#: Short enough for a test to see a lease lapse and a host fall silent.
FAST = {"lease_every": 0.05}
HOST = {"alive_every": 0.05, "lease_lapse": 0.4}
SILENT = 0.3


def sources() -> SourceSet:
    return SourceSet([ListSource("rec"), AsyncListSource("unpaced"), TickingSource("tick")])


class Stack:
    """A pipeline's module hosts, a run host and the server's tracker of run hosts."""

    def __init__(self, *modules, name: str = "w1") -> None:
        self.transport = InMemoryTransport()
        self.pipeline = Pipeline("app", sources, modules=modules)
        self.host = RunHost(self.pipeline, self.transport, name=name, **HOST)
        self.hosts = RunHosts("app", self.transport, silent_after=SILENT, wait=1.0)
        self.errors: list[tuple[str, ErrorEvent]] = []
        self._tasks: list[asyncio.Task] = []
        self._runs: list = []

    async def __aenter__(self) -> Stack:
        self._tasks.append(asyncio.create_task(serve_hosts(self.pipeline.hosts(self.transport))))
        self._tasks.append(asyncio.create_task(self.hosts.serve()))
        self.serving = asyncio.create_task(self.host.serve())
        await asyncio.sleep(0)
        return self

    async def __aexit__(self, *exc) -> None:
        for run in self._runs:
            await run.stop()
        await cancel_and_wait(self.serving, *self._tasks, ignore=(Exception,))

    def remote(self, key: str = "client-1") -> RemoteRun:
        run = RemoteRun(key, self.pipeline, self.transport, self.hosts, on_error=self._report, **FAST)
        self._runs.append(run)
        return run

    async def relay(self, key: str = "client-1") -> RemoteRun:
        run = self.remote(key)
        await run.start()
        return run

    async def local(self, key: str = "local") -> PipelineRun:
        run = PipelineRun(key, self.pipeline, self.transport)
        self._runs.append(run)
        await run.start()
        return run

    def _report(self, key: str, event: ErrorEvent) -> None:
        self.errors.append((key, event))


async def test_a_relayed_run_opens_where_a_local_one_does_with_the_server_s_run_id():
    async with Stack(FrameCounter) as stack:
        relay = await stack.relay()
        local = await stack.local()
        hosted = stack.host.run("client-1")
        assert hosted is not None and hosted.hosted and hosted.run_id == relay.run_id
        await until(lambda: relay.frame is not None)
        mine, theirs = relay.status(), local.status()
        for field in ("mode", "source", "sources", "paused", "loop", "ended", "can_seek", "coverage_start", "coverage_end"):
            assert getattr(mine, field) == getattr(theirs, field), field
        assert relay.frame.timestamp == local.frame.timestamp == at(0)
        assert mine.cursor == theirs.cursor == at(0)
        assert relay.host == "w1"


async def test_play_reaches_the_modules_and_their_commands_reach_the_hosted_player():
    async with Stack(FrameCounter) as stack:
        relay = await stack.relay()
        relay.dispatch(PlayCommand())
        # The counter pauses the player at its fifth frame, from the module host.
        await until(lambda: relay.latest.get(NumberResult) is not None and relay.latest.get(NumberResult).result.value >= 5)
        await until(lambda: relay.status().paused)
        assert relay.status().cursor == relay.frame.timestamp
        assert relay.frame.timestamp >= at(4 / 20)


async def test_seek_step_switch_and_speed_reach_the_hosted_run():
    async with Stack(FrameCounter) as stack:
        relay = await stack.relay()
        relay.dispatch(SeekCommand(at=at(0.5)))
        await until(lambda: relay.status().cursor == at(0.5))
        assert relay.frame.timestamp == at(0.5) and relay.stream_key.stream >= 2
        relay.dispatch(StepCommand(n=-2))
        await until(lambda: relay.status().cursor == at(0.4))
        relay.dispatch(SpeedCommand(speed=2.0))
        await until(lambda: relay.status().speed == 2.0)
        relay.dispatch(SwitchSourceCommand(source="unpaced"))
        await until(lambda: relay.status().source == "unpaced" and relay.status().ended)
        assert relay.frame.timestamp == at(19 / 20)


async def test_a_relay_refuses_what_the_run_would_with_the_same_words():
    async with Stack(FrameCounter) as stack:
        relay = await stack.relay()
        local = await stack.local()
        on_recording = [
            SeekCommand(at=at(5)),
            SeekCommand(at=at(-2), until=at(-1)),
            SwitchSourceCommand(source="nowhere"),
            Unanswered(),
        ]
        for command in on_recording:
            with pytest.raises((CommandRefused, NoReceiver)) as theirs:
                local.dispatch(command)
            with pytest.raises(type(theirs.value)) as mine:
                relay.dispatch(command)
            assert str(mine.value) == str(theirs.value), command.name
        for run in (relay, local):
            run.dispatch(SwitchSourceCommand(source="unpaced"))
        await until(lambda: relay.status().source == local.status().source == "unpaced")
        for command in (PlayCommand(), SeekCommand(at=at(0.5)), StepCommand(n=-1)):
            with pytest.raises(CommandRefused) as theirs:
                local.dispatch(command)
            with pytest.raises(CommandRefused) as mine:
                relay.dispatch(command)
            assert str(mine.value) == str(theirs.value) == f"{command.name} does not apply: unpaced is not playable"
        for run in (relay, local):
            run.dispatch(SwitchSourceCommand(source="tick"))
        await until(lambda: relay.status().mode == local.status().mode == "live")
        with pytest.raises(CommandRefused, match="does not apply to a live source"):
            relay.dispatch(PauseCommand())


async def test_on_a_live_source_the_relay_follows_its_shared_run():
    async with Stack(FrameCounter) as stack:
        (live,) = await start_live_runs(stack.pipeline, stack.transport)
        try:
            relay = await stack.relay()
            relay.dispatch(SwitchSourceCommand(source="tick"))
            await until(lambda: relay.following == "live.tick")
            await until(lambda: relay.frame is not None and live.frame is not None and relay.frame.timestamp >= live.frame.timestamp - timedelta(seconds=1))
            # One instance counts the live frames for everyone; this view reads its results.
            await until(lambda: relay.latest.get(NumberResult) is not None)
            assert relay.latest.get(NumberResult).app.uuid == live.latest.get(NumberResult).app.uuid
            # Its own run, in the worker, opened no live stream.
            assert stack.host.run("client-1").sources.instances["tick"].opened == 0
            relay.dispatch(SwitchSourceCommand(source="rec"))
            await until(lambda: relay.following is None and relay.status().mode == "replay")
        finally:
            await live.stop()


async def test_stopping_the_relay_stops_the_hosted_run_and_its_module_instances():
    async with Stack(FrameCounter) as stack:
        closed = stack.transport.subscribe(PipelineClosed, app="app", key="client-1")
        relay = await stack.relay()
        assert stack.host.keys() == ["client-1"]
        await relay.stop("idle")
        await until(lambda: stack.host.keys() == [])
        key, message = await asyncio.wait_for(closed.get(), 2)
        assert message.reason == "idle" and StreamKey.parse(key).run_id == relay.run_id


async def test_a_run_whose_lease_lapses_is_stopped_by_its_host():
    async with Stack() as stack:
        # What a server that died after opening it leaves behind: one RunOpen, no lease.
        await stack.transport.publish(RunOpen(timestamp=utcnow(), host="w1"), app="app", key="gone#42")
        await until(lambda: stack.host.keys() == ["gone"])
        await until(lambda: stack.host.keys() == [], timeout=3)


async def test_a_lease_for_a_run_the_host_does_not_run_fails_the_relay_and_a_reload_gets_a_new_run():
    async with Stack() as stack:
        registry = PipelineRegistry(lambda key: stack.remote(key))
        relay = await registry.acquire("client-1")
        # The host restarted under the same name and lost the run.
        held = stack.host._runs.pop(("client-1", relay.run_id))
        await held.run.stop()
        await until(lambda: relay.failed)
        assert "restarted" in relay.status().error and relay.status().ended
        with pytest.raises(CommandRefused, match="restarted"):
            relay.dispatch(PlayCommand())
        assert [event.message for _, event in stack.errors] == ["the run stopped"]
        again = await registry.acquire("client-1")
        assert again is not relay and not again.failed and again.run_id > relay.run_id
        assert registry.watchers("client-1") == 2  # the old socket still releases this key
        await registry.stop_all()


async def test_a_host_that_falls_silent_fails_its_runs():
    async with Stack() as stack:
        relay = await stack.relay()
        await cancel_and_wait(stack.serving)
        await until(lambda: relay.failed, timeout=3)
        assert "w1 stopped answering" in relay.status().error


async def test_new_runs_go_to_the_least_loaded_host():
    async with Stack(name="w1") as stack:
        second = RunHost(stack.pipeline, stack.transport, name="w2", **HOST)
        serving = asyncio.create_task(second.serve())
        try:
            await until(lambda: sorted(stack.hosts.hosts()) == ["w1", "w2"])
            relays = [await stack.relay(f"c{i}") for i in range(4)]
            assert sorted(relay.host for relay in relays) == ["w1", "w1", "w2", "w2"]
            assert len(stack.host.keys()) == len(second.keys()) == 2
        finally:
            await cancel_and_wait(serving, ignore=(Exception,))


async def test_without_a_run_host_a_run_does_not_start():
    transport = InMemoryTransport()
    pipeline = Pipeline("app", sources)
    hosts = RunHosts("app", transport, wait=0.1)
    tracking = asyncio.create_task(hosts.serve())
    run = RemoteRun("client-1", pipeline, transport, hosts)
    with pytest.raises(NoRunHost):
        await run.start()
    await run.stop()
    await cancel_and_wait(tracking)


async def test_a_run_that_fails_to_start_on_its_host_is_refused(monkeypatch):
    original = PipelineRun.start

    async def failing(self):
        if self.hosted:
            raise OSError("the recording is gone")
        await original(self)

    monkeypatch.setattr(PipelineRun, "start", failing)
    async with Stack() as stack:
        gone = stack.transport.subscribe(RunGone, app="app")
        run = stack.remote()
        with pytest.raises(RuntimeError, match="the recording is gone"):
            await run.start()
        _, message = await asyncio.wait_for(gone.get(), 2)
        assert "failed to start on w1" in message.reason and stack.host.keys() == []


async def test_a_host_says_it_is_alive_with_its_load():
    async with Stack() as stack:
        alive = stack.transport.subscribe(RunHostAlive, app="app")
        await stack.relay()
        await until(lambda: stack.hosts.hosts() == ["w1"])
        while True:
            _, message = await asyncio.wait_for(alive.get(), 2)
            if message.runs == 1:
                break
        assert message.host == "w1"
