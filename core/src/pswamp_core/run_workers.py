# SPDX-License-Identifier: Apache-2.0
# Copyright Contributors to the p-SWAMP Project.

"""Run workers: a client's run read in a process of its own, not the server's.

The server keeps what is per connection, the sockets and the commands; a **run worker**
(``python -m pswamp_core.worker`` with ``PSWAMP_WORKER_RUNS``) reads each client's sources,
paces them and publishes the frames, as the server did (ADR-021). The two meet on the
transport, under the run's key, as a run and its module hosts always have::

    server: RemoteRun (the relay)                    run worker: RunHost
    start   ── RunOpen(host) ───────────────────────▶ builds PipelineRun(key, run_id=…, hosted=True)
            ◀── PlayerStatus, frames ────────────────  under key#run id.stream, as every run publishes
    every LEASE_EVERY_S ── RunOpen(lease=True) ─────▶ keeps it; a run not leased for LEASE_LAPSE_S stops
    dispatch(command) ── the command, under the key ─▶ the run's router, or a module, as ever
    stop    ── RunClose ────────────────────────────▶ stops it, and it says PipelineClosed, as ever
            ◀── RunHostAlive(host, runs), every ALIVE_EVERY_S, under the host's name
            ◀── RunGone: the host does not hold that run (it restarted), or it failed to start

- **The run is the same ``PipelineRun``**, with ``hosted=True``: its sources, its router and
  its pacing, one clock, in the worker (ADR-005, ADR-006). It puts every frame and every
  ``PlayerStatus`` on the transport, where its viewers are, and leaves following a live
  source's shared run, and the modules' results, to the relay.
- **The relay is what a page reads** (``BaseRun``): its ``latest``, ``frame``, ``changes()``
  and ``status()`` come off the transport. Its status is the run's last ``PlayerStatus``,
  with the cursor at the newest frame. A player command it refuses at once from that status
  (``player_refusal``: the web API's 409), and the run's router checks it again when it
  arrives, as in the server.
- **The server gives the run its id** (``next_run_id``, in ``RunOpen``'s key), so the run ids
  of one key still increase, which is what a module host relies on (``pswamp_core.keys``).
- **A new run goes to the least loaded host** heard from in the last ``HOST_SILENT_S``
  (``RunHosts``). A host that falls silent, or that says ``RunGone``, leaves its relays
  ``failed``: their status says so, and the next viewer gets a new run
  (``PipelineRegistry.acquire``). A run's place in its recording is lost with its worker,
  as it is with the server.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import socket
import time
from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING

from pswamp_models.common import ErrorEvent, RunClose, RunGone, RunHostAlive, RunOpen
from pswamp_models.player import PlayerStatus

from .active_source import player_refusal
from .command_routing import CommandRefused
from .keys import StreamKey
from .log import get_logger
from .pipeline import BaseRun, PipelineRun
from .playable import Playable
from .subscription import Overflow
from .time_range import TimeRange
from .transport import Outbox
from .util.tasks import cancel_and_wait, finish
from .util.time import utcnow

if TYPE_CHECKING:
    from collections.abc import Callable
    from datetime import datetime

    from pswamp_models.common import Command

    from .pipeline import Pipeline
    from .transport import Transport, TransportSubscription

__all__ = [
    "ALIVE_EVERY_S",
    "HOST_SILENT_S",
    "LEASE_EVERY_S",
    "LEASE_LAPSE_S",
    "NoRunHost",
    "RemoteRun",
    "RunHost",
    "RunHosts",
    "host_name",
    "serve_run_hosts",
]

logger = get_logger("pswamp_core.run_workers")

#: How often the server renews the lease of each run it relays.
LEASE_EVERY_S = 2.0
#: A run whose lease was not renewed for this long is stopped by its host: the server is gone.
LEASE_LAPSE_S = 10.0
#: How often a run host says it is up.
ALIVE_EVERY_S = 2.0
#: A run host not heard from for this long is taken for gone.
HOST_SILENT_S = 10.0
#: How long a new run waits for a run host, when none has been heard from yet.
PICK_WAIT_S = 10.0
#: How long a new run waits for its host to say where its player is.
READY_TIMEOUT_S = 20.0


def host_name() -> str:
    """This process's name as a run host: its machine's (a container's, a pod's) and its pid."""
    return f"{socket.gethostname()}.{os.getpid()}"


class NoRunHost(RuntimeError):
    """No run worker for the app has been heard from."""


# --- the server's side ---------------------------------------------------------------------


class RunHosts:
    """The run hosts of one app that the server hears from, and how many runs each runs.

    ``serve`` listens until cancelled; ``pick`` names the host for a new run.
    """

    def __init__(
        self,
        app: str,
        transport: Transport,
        *,
        silent_after: float = HOST_SILENT_S,
        wait: float = PICK_WAIT_S,
    ) -> None:
        self.app = app
        self.transport = transport
        self.silent_after = silent_after
        self.wait = wait
        #: Each host heard from: when (monotonic), the runs it said it runs, and the runs given
        #: to it since (so that new runs spread before it says again).
        self._seen: dict[str, list[float]] = {}
        self._heard = asyncio.Event()

    def alive(self, host: str) -> bool:
        """Whether ``host`` was heard from in the last ``silent_after`` seconds."""
        seen = self._seen.get(host)
        return seen is not None and time.monotonic() - seen[0] <= self.silent_after

    def hosts(self) -> list[str]:
        """The hosts alive now."""
        return [host for host in self._seen if self.alive(host)]

    async def pick(self) -> str:
        """The host alive now that runs the fewest runs. Waits up to ``wait`` seconds for one
        to be heard from; then raises ``NoRunHost``."""
        deadline = time.monotonic() + self.wait
        while True:
            alive = self.hosts()
            if alive:
                host = min(alive, key=lambda h: (self._seen[h][1] + self._seen[h][2], h))
                self._seen[host][2] += 1
                return host
            left = deadline - time.monotonic()
            if left <= 0:
                raise NoRunHost(f"no run worker for {self.app} has been heard from in {self.silent_after:g} s")
            self._heard.clear()
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._heard.wait(), left)

    async def serve(self) -> None:
        """Hear the hosts until cancelled."""
        await self.transport.open()
        with self.transport.subscribe(RunHostAlive, app=self.app, overflow=Overflow.GROW) as alive:
            async for _, message in alive:
                if message.host not in self._seen:
                    logger.info("%s: run worker %s is up", self.app, message.host)
                self._seen[message.host] = [time.monotonic(), message.runs, 0]
                self._heard.set()


class RemoteRun(BaseRun):
    """A client's run that a run worker runs, as the server's pages and commands see it. See
    the module docstring.

    Args:
        key: The client's id.
        pipeline: The app's pipeline.
        transport: The process's transport.
        hosts: The app's run hosts, which this run picks its host from.
        on_error: As ``PipelineRun``'s; also told when the host is gone.
        lease_every: How often it renews its lease.
        ready_timeout: How long ``start`` waits for the host to say where the player is.
    """

    def __init__(
        self,
        key: str,
        pipeline: Pipeline,
        transport: Transport,
        hosts: RunHosts,
        *,
        on_error: Callable[[str, ErrorEvent], None] | None = None,
        lease_every: float = LEASE_EVERY_S,
        ready_timeout: float = READY_TIMEOUT_S,
    ) -> None:
        super().__init__(key, pipeline, transport, on_error=on_error)
        self.hosts = hosts
        self.lease_every = lease_every
        self.ready_timeout = ready_timeout
        #: The run host that runs it, once picked.
        self.host: str | None = None
        #: The run's last ``PlayerStatus``, and the cursor: the newest frame's time since.
        self._status: PlayerStatus | None = None
        self._cursor: datetime | None = None
        #: Why the run cannot play on, once it cannot.
        self._error: str | None = None
        self._ready = asyncio.Event()
        #: What the run's sources publish as frames: what its host puts on the transport.
        self._catalog = pipeline.sources()
        self._frame_models = tuple(dict.fromkeys(source.model for source in self._catalog.instances.values()))

    # -- the player, as the run says it ------------------------------------------------------

    def _player_status(self) -> PlayerStatus:
        if self._status is None:
            raise RuntimeError(f"{self.key}: the run has not said where its player is yet")
        update: dict[str, object] = {"timestamp": utcnow(), "cursor": self._cursor}
        if self._error is not None:
            update |= {"error": self._error, "ended": True, "paused": True}
        return self._status.model_copy(update=update)

    def _validate_player(self, command: Command) -> None:
        if self._error is not None:
            raise CommandRefused(self._error)
        status = self._status
        if status is None:
            raise CommandRefused("the player is not running")
        refusal = player_refusal(
            command,
            sources=status.sources,
            source=status.source,
            live=status.mode == "live",
            playable=isinstance(self._source_named(status.source), Playable),
            coverage=TimeRange(status.coverage_start, status.coverage_end) if status.can_seek else None,
        )
        if refusal is not None:
            raise CommandRefused(refusal)

    # -- lifecycle -----------------------------------------------------------------------------

    async def start(self) -> None:
        """Pick a host, have it build the run, and wait until the run says where its player
        is. Raises ``NoRunHost`` when there is no host, ``RuntimeError`` when the host does
        not start the run."""
        if self._started:
            return
        self._started = True
        app, key, subscribe = self.pipeline.app, self.key, self.transport.subscribe
        await self.transport.open()
        frames = subscribe(*self._frame_models, app=app, key=key)
        player = subscribe(PlayerStatus, RunGone, app=app, key=key, overflow=Overflow.GROW)
        self._subscriptions += [frames, player]
        self._take_results()
        for subscription in self._subscriptions:
            await subscription.ready(READY_TIMEOUT_S)
        self.outbox.start()
        self._tasks.append(asyncio.create_task(self._receive_frames(frames), name=f"{app}@{key}.frames"))
        self._tasks.append(asyncio.create_task(self._receive_player(player), name=f"{app}@{key}.player"))
        self.host = await self.hosts.pick()
        self.outbox.publish(RunOpen(timestamp=utcnow(), host=self.host))
        try:
            await asyncio.wait_for(self._ready.wait(), self.ready_timeout)
        except TimeoutError:
            raise RuntimeError(
                f"run worker {self.host} did not start the run for {key} within {self.ready_timeout:g} s"
            ) from None
        if self._status is None:
            raise RuntimeError(self._error or f"run worker {self.host} did not start the run for {key}")
        logger.info("%s: run %s is on run worker %s", app, self.stream_key, self.host)
        self._tasks.append(asyncio.create_task(self._keep(), name=f"{app}@{key}.lease"))

    async def _teardown(self, reason: str) -> None:
        await self._close_view()
        if self.host is not None:
            self.outbox.publish(RunClose(timestamp=utcnow(), reason=reason))
        await self.outbox.close()

    # -- what the run publishes ----------------------------------------------------------------

    def _note_stream(self, key: str) -> bool:
        """Take the stream number of a message of this run under ``key``; whether the
        message is of the run's current stream (not of one it has started over from)."""
        stream = StreamKey.parse(key).stream
        if stream > self._stream:
            self._stream = stream
            self.outbox.key = str(self.stream_key)
            self._cursor = None
        return stream >= self._stream

    def _move_cursor(self, moment: datetime | None) -> None:
        """Within a stream time only goes forward: the cursor is the latest moment seen."""
        if moment is not None and (self._cursor is None or moment > self._cursor):
            self._cursor = moment

    async def _receive_frames(self, frames: TransportSubscription) -> None:
        async for key, frame in frames:
            if not self._ours(key) or not self._note_stream(key):
                continue
            self.frame = frame
            self._move_cursor(frame.timestamp)
            self._remember(frame)

    async def _receive_player(self, player: TransportSubscription) -> None:
        async for key, message in player:
            if not self._ours(key):
                continue
            if isinstance(message, RunGone):
                self._fail(message.reason)
                self._ready.set()
                continue
            # Statuses come in order among themselves, so each is the newest; frames come on a
            # topic of their own, and one of a new stream may come first. Then the status
            # still says what the player does, but its cursor is from before the stream
            # started over.
            if self._note_stream(key):
                self._move_cursor(message.cursor)
            self._status = message
            self._follow(message)
            self._remember(message)
            self._ready.set()

    async def _keep(self) -> None:
        """Renew the lease while the host is alive; when it falls silent, fail."""
        assert self.host is not None
        while True:
            await asyncio.sleep(self.lease_every)
            if not self.hosts.alive(self.host):
                self._fail(f"the run worker {self.host} stopped answering")
                return
            self.outbox.publish(RunOpen(timestamp=utcnow(), host=self.host, lease=True))

    def _fail(self, reason: str) -> None:
        """The run cannot play on: say so in its status and on its viewers' trays."""
        if self._error is not None:
            return
        self._error = f"{reason}; reload the page to start the run again"
        self.failed = True
        logger.error("%s: run %s failed: %s", self.pipeline.app, self.stream_key, reason)
        if self._on_error is not None:
            self._on_error(
                self.key,
                ErrorEvent(timestamp=utcnow(), source="server", message="the run stopped", detail=self._error),
            )
        self._wake()


# --- the run worker's side -------------------------------------------------------------------


@dataclass
class _Hosted:
    run: PipelineRun
    #: When its lease was last renewed (monotonic).
    leased: float
    start: asyncio.Task | None = None


class RunHost:
    """Runs one app's client runs for the server's relays. See the module docstring.

    Args:
        pipeline: The app's pipeline.
        transport: The process's transport (a broker's, in a run worker).
        name: Its name, which the server addresses runs to; ``host_name()`` by default.
        lease_lapse: A run not leased for this long is stopped.
        alive_every: How often it says it is up.
    """

    def __init__(
        self,
        pipeline: Pipeline,
        transport: Transport,
        *,
        name: str | None = None,
        lease_lapse: float = LEASE_LAPSE_S,
        alive_every: float = ALIVE_EVERY_S,
    ) -> None:
        self.pipeline = pipeline
        self.app = pipeline.app
        self.transport = transport
        self.name = name or host_name()
        self.lease_lapse = lease_lapse
        self.alive_every = alive_every
        #: Its runs, by key and run id.
        self._runs: dict[tuple[str, int], _Hosted] = {}
        self._stopping: set[asyncio.Task] = set()
        self.outbox = Outbox(transport, app=self.app, key=self.name, label=f"run host {self.name}")

    def keys(self) -> list[str]:
        """The keys of the runs it runs."""
        return [key for key, _ in self._runs]

    def run(self, key: str) -> PipelineRun | None:
        """The newest run it runs for ``key``, if any."""
        held = [hosted for (k, _), hosted in self._runs.items() if k == key]
        return max(held, key=lambda hosted: hosted.run.run_id).run if held else None

    async def serve(self) -> None:
        """Take the server's orders and run the runs until cancelled; then stop them all."""
        await self.transport.open()
        orders = self.transport.subscribe(RunOpen, RunClose, app=self.app, overflow=Overflow.GROW)
        await orders.ready(READY_TIMEOUT_S)
        self.outbox.start()
        tasks = [
            asyncio.create_task(self._take(orders), name=f"{self.app}.runs"),
            asyncio.create_task(self._announce(), name=f"{self.app}.runs.alive"),
            asyncio.create_task(self._sweep(), name=f"{self.app}.runs.sweep"),
        ]
        logger.info("hosting the client runs of %s as %s, over %s", self.app, self.name, self.transport.name)
        try:
            await asyncio.gather(*tasks)
        finally:
            await cancel_and_wait(*tasks, ignore=(Exception,))
            orders.close()
            await finish(self._shut_down())

    async def _shut_down(self) -> None:
        for ident in list(self._runs):
            self._stop(ident, "shutdown")
        if self._stopping:
            await asyncio.gather(*self._stopping, return_exceptions=True)
        await self.outbox.close()

    async def _take(self, orders: TransportSubscription) -> None:
        async for key, order in orders:
            where = StreamKey.parse(key)
            ident = (where.run, where.run_id)
            if isinstance(order, RunClose):
                if ident in self._runs:
                    logger.info("%s: stopping run %s (%s)", self.app, key, order.reason)
                    self._stop(ident, order.reason)
                continue
            if order.host != self.name:
                continue
            hosted = self._runs.get(ident)
            if hosted is not None:
                hosted.leased = time.monotonic()
            elif order.lease:
                # A lease for a run this host does not run: it restarted, and lost it.
                self._gone(where, f"the run worker {self.name} does not run it (it restarted)")
            else:
                self._open(where)

    def _open(self, where: StreamKey) -> None:
        run = PipelineRun(where.run, self.pipeline, self.transport, run_id=where.run_id, hosted=True)
        hosted = self._runs[(where.run, where.run_id)] = _Hosted(run, time.monotonic())
        hosted.start = asyncio.create_task(self._start(where, hosted), name=f"{self.app}@{where.run}.start")

    async def _start(self, where: StreamKey, hosted: _Hosted) -> None:
        try:
            await hosted.run.start()
        except Exception as error:
            logger.exception("%s: run %s failed to start", self.app, where)
            if self._runs.get((where.run, where.run_id)) is hosted:
                del self._runs[(where.run, where.run_id)]
            with contextlib.suppress(Exception):
                await hosted.run.stop("failed")
            self._gone(where, f"the run failed to start on {self.name}: {type(error).__name__}: {error}")
            return
        logger.info("%s: run %s started (%d runs)", self.app, where, len(self._runs))

    def _stop(self, ident: tuple[str, int], reason: str) -> None:
        hosted = self._runs.pop(ident, None)
        if hosted is None:
            return
        task = asyncio.create_task(self._stop_run(hosted, reason), name=f"{self.app}@{ident[0]}.stop")
        self._stopping.add(task)
        task.add_done_callback(self._stopping.discard)

    async def _stop_run(self, hosted: _Hosted, reason: str) -> None:
        if hosted.start is not None:
            await cancel_and_wait(hosted.start, ignore=(Exception,))
        try:
            await hosted.run.stop(reason)
        except Exception:
            logger.exception("%s: run %s failed to stop", self.app, hosted.run.key)

    def _gone(self, where: StreamKey, reason: str) -> None:
        self.outbox.publish(RunGone(timestamp=utcnow(), reason=reason), key=str(where.at(0)))

    async def _announce(self) -> None:
        while True:
            self.outbox.publish(RunHostAlive(timestamp=utcnow(), host=self.name, runs=len(self._runs)))
            await asyncio.sleep(self.alive_every)

    async def _sweep(self) -> None:
        """Stop each run whose lease lapsed: the server that wanted it is gone."""
        while True:
            await asyncio.sleep(min(1.0, self.lease_lapse / 4))
            now = time.monotonic()
            for ident, hosted in list(self._runs.items()):
                if now - hosted.leased > self.lease_lapse:
                    logger.warning("%s: run %s#%s was not leased for %g s; stopping it", self.app, *ident, self.lease_lapse)
                    self._stop(ident, "lease")


async def serve_run_hosts(hosts: Sequence[RunHost]) -> None:
    """Serve every run host until cancelled."""
    if hosts:
        await asyncio.gather(*(host.serve() for host in hosts))
