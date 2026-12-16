"""The self-running demo's backend: which page drives it, and the known state each round starts from.

The demo runs in the browser (``app/client-web/src/demo/``, opened as ``/?demo=1``): it drives the
pages as a visitor would, with the same commands. Here is what only the server can do:

* **Which page drives it.** The grid is everyone's, so two pages each running the tour would fight
  over it. A page that starts a round names itself (``driver``), and the latest wins: the socket
  tells every demo page who drives, and a page that is no longer the driver stops.
* **The known state.** ``POST /start`` resets the grid (``cim_graph.api.reset_grid``) once the
  system is ready for it (the grid loaded, 503; the simulation streaming, 409), then checks that the
  reset took (``_unsettled``): the simulation said it started over, the graph is still as the reset
  left it, an islanding assessment made since finds the grid whole, and no alarm is open, for at
  least ``SETTLE_MIN_S``. A reset that has not taken within ``SETTLE_MAX_S`` is made again, up to
  ``RESETS`` times; one the graph changed after (protection tripping a line) at once. Then it forgets
  the history every viewer sees: the alarms, the outage log, the modes found and the simulation's
  announcements. Each round then begins from the same screen. Waiting for the alarms matters: a
  module that still holds an alarm open would raise no new one when the round makes the next island.

It is the one app package that drives others (``cim_graph``, ``grid_monitor``); nothing imports it.
Like ``POST /api/cim-graph/reset``, anyone who can reach the server can start a round, and it clears
the alarm list for every viewer.
"""

import asyncio
import contextlib
import time
from collections.abc import Iterator
from datetime import datetime, timezone

from fastapi import APIRouter, FastAPI, HTTPException, WebSocket
from shared import ClientId, CommandAck, get_logger, read_client_id, refuse_socket

from cim_graph import api as cim_graph
from grid_monitor.live import LIVE
from pswamp_core.util.tasks import cancel_and_wait
from pswamp_web.pump import offer, serve_updates

from .model import DemoStartBody, DemoState

logger = get_logger("demo")
router = APIRouter()

#: The least a round waits after the reset: the measurement window then holds mostly frames from after it.
SETTLE_MIN_S = 10.0
#: The most a reset is given to take (normally about 25 s: the islanding detector's window, then the
#: time it holds its alarm); past it, the grid is reset again.
SETTLE_MAX_S = 45.0
#: How many resets a round tries before it begins anyway. A page waits 180 s for its round.
RESETS = 3
POLL_S = 0.5


class _Reset:
    """A reset of the grid: when (epoch seconds), and what it left in the graph."""

    def __init__(self, at: float, switches: dict[str, bool], out_of_service: set[str]) -> None:
        self.at, self.switches, self.out_of_service = at, switches, out_of_service


async def _reset(client_id: str) -> _Reset:
    """Reset the grid (503 while it loads), and note what the reset left in the graph."""
    at = time.time()
    await cim_graph.reset_grid(client_id)
    state = await cim_graph.graph.known()
    return _Reset(at, dict(state.switches), set(state.out_of_service))


async def _settle(reset: _Reset) -> str | None:
    """Wait for ``reset`` to take, at least ``SETTLE_MIN_S``: ``None`` once it has, or why it has not:
    at once when the graph changed since, else after ``SETTLE_MAX_S``."""
    started = time.monotonic()
    while True:
        await asyncio.sleep(POLL_S)
        problem, final = await _unsettled(reset)
        waited = time.monotonic() - started
        if problem is None and waited >= SETTLE_MIN_S:
            return None
        if final or waited >= SETTLE_MAX_S:
            return problem or "it took too long"


async def _unsettled(reset: _Reset) -> tuple[str | None, bool]:
    """Why the grid is not yet as ``reset`` should leave it (``None`` when it is), and whether waiting
    cannot help."""
    state = await cim_graph.graph.known()
    if dict(state.switches) != reset.switches or set(state.out_of_service) != reset.out_of_service:
        out = sorted(set(state.out_of_service) - reset.out_of_service)
        return f"the graph changed after the reset; out of service since: {', '.join(out) or 'none'}", True
    since = datetime.fromtimestamp(reset.at, timezone.utc)
    if not any(event.kind == "reset" and event.timestamp >= since for event in cim_graph.graph.message().events):
        return "the simulation has not said it started over", False
    if not LIVE.feed_status().streaming:
        return "no frames", False
    if not LIVE.whole_since(reset.at):
        return "no islanding assessment since the reset finds the grid whole", False
    if LIVE.alarms.has_open():
        return "an alarm is still open", False
    return None, False


class Demo:
    """The driver, the phase, and the round being prepared."""

    def __init__(self) -> None:
        self.state = DemoState(driver=None, round=None, phase="idle", since=None)
        self._views: list[asyncio.Queue] = []
        self._preparing: asyncio.Task | None = None

    def _set(self, **changes) -> None:
        self.state = self.state.model_copy(update={**changes, "since": time.time()})
        for queue in self._views:
            offer(queue)

    @contextlib.contextmanager
    def updates(self) -> Iterator[asyncio.Queue]:
        """A queue woken by every change of the state, for as long as a socket is open."""
        queue: asyncio.Queue = asyncio.Queue(maxsize=8)
        self._views.append(queue)
        try:
            yield queue
        finally:
            self._views.remove(queue)

    async def start(self, driver: str, round_: str, client_id: str) -> None:
        """Reset the grid, make ``driver`` the driver, and prepare its round in the background.
        ``HTTPException`` while the system is not ready for a reset (503, 409): the page tries again."""
        if not LIVE.feed_status().streaming:
            raise HTTPException(409, "the simulation is not running yet: no frames")
        reset = await _reset(client_id)
        # No await from here on, so two starts at once cannot both keep a round of their own.
        if self._preparing is not None:
            self._preparing.cancel()
        self._set(driver=driver, round=round_, phase="preparing")
        self._preparing = asyncio.create_task(self._prepare(client_id, reset), name="demo.prepare")
        logger.info("client %s: demo round %s was started by %s", client_id, round_, driver)

    async def _prepare(self, client_id: str, reset: _Reset) -> None:
        started, round_ = time.monotonic(), self.state.round
        for attempt in range(1, RESETS + 1):
            if attempt > 1:
                reset = await _reset(client_id)
            problem = await _settle(reset)
            if problem is None:
                break
            logger.warning("demo round %s: the reset did not take (%s); attempt %d of %d", round_, problem, attempt, RESETS)
        else:
            logger.warning("demo round %s: the grid could not be reset; it begins anyway", round_)
        LIVE.clear_history()
        await cim_graph.graph.clear_events()  # the graph is made anew by each lifespan: look it up now
        self._set(phase="ready")
        logger.info("demo round %s may begin, %.0f s after its first reset", round_, time.monotonic() - started)

    async def stop(self) -> None:
        if self._preparing is not None:
            await cancel_and_wait(self._preparing, ignore=(Exception,))
            self._preparing = None


DEMO = Demo()


@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    global DEMO
    DEMO = Demo()
    try:
        yield
    finally:
        await DEMO.stop()


# --- REST commands ----------------------------------------------------------


@router.post("/start", operation_id="demo_start")
async def start(body: DemoStartBody, client_id: ClientId) -> CommandAck:
    """Start a round of the demo, driven by ``driver``: reset the grid, and once it has settled, clear
    the alarms, the outage log, the modes and the simulation's announcements, for every viewer. The
    socket says when the round may begin (``ready``), and tells the previous driver it no longer
    drives. A reset that did not take (the grid still split, the graph changed since) is made again.
    503 while the grid loads, 409 while the simulation sends no frames."""
    await DEMO.start(body.driver, body.round, client_id)
    return CommandAck(applied="start")


# --- websocket endpoint (downstream only) -----------------------------------


@router.websocket("/ws")
async def ws_endpoint(ws: WebSocket) -> None:
    if read_client_id(ws) is None:
        await refuse_socket(ws)
        return
    await ws.accept()
    with DEMO.updates() as updates:
        await serve_updates(ws, updates, lambda _event: DEMO.state)
