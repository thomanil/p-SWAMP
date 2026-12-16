# SPDX-License-Identifier: Apache-2.0
# Copyright Contributors to the p-SWAMP Project.

"""Keep the garbage collector's pauses short in the server's process: freeze its long-lived heap.

The server holds the grid of the CIM graph, read by its writer and its readers, as about a
million objects tracked by the garbage collector (rdflib terms, LazyCIM objects and their dicts,
for Nordic44). Python's collector walks every one of them in each full collection, and the server
makes enough cyclic garbage (a SCADA scan written every 2 s, among other things) to run one every
few seconds: each held the event loop for about 200 ms, so every socket stalled and ``/healthz``
answered late, whoever was connected.

``gc.freeze()`` moves every object alive into a permanent generation that collections skip, so a
full collection walks only what came after. What was frozen and later becomes garbage in a cycle
is reclaimed only once it is unfrozen, so this does it again every period, ``unfreeze``, collect,
``freeze``: one long pause per period instead of one every few seconds, and nothing kept longer
than a period. The first ones come soon after the start and are spaced out by doubling up to the
period, so that the grid, which loads in the background, is frozen soon after it has loaded,
however long that takes.

``PSWAMP_GC_FREEZE_PERIOD``: seconds between two freezes (default 600); ``0`` turns it off.
"""

from __future__ import annotations

import asyncio
import gc
import os
import time
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, suppress
from typing import Any

from .log import get_logger

logger = get_logger("pswamp.heap")

PERIOD_VARIABLE = "PSWAMP_GC_FREEZE_PERIOD"
DEFAULT_PERIOD = 600.0
#: The first freeze, seconds after the start; each next one comes twice as long after, up to the period.
FIRST = 30.0


def period() -> float:
    """``PSWAMP_GC_FREEZE_PERIOD``, else ``DEFAULT_PERIOD``. Raises ``ValueError`` for anything but a
    number of seconds, 0 or more."""
    value = os.environ.get(PERIOD_VARIABLE, "").strip()
    if not value:
        return DEFAULT_PERIOD
    try:
        seconds = float(value)
    except ValueError:
        seconds = -1.0
    if not seconds >= 0:
        raise ValueError(f"{PERIOD_VARIABLE} must be a number of seconds, 0 or more, not {value!r}")
    return seconds


def schedule(every: float, first: float = FIRST) -> Iterator[float]:
    """The waits between freezes: ``first``, then doubling, up to ``every``, then ``every`` for ever."""
    wait = min(first, every)
    while True:
        yield wait
        wait = min(wait * 2, every)


def refreeze() -> dict[str, Any]:
    """Unfreeze, collect everything, freeze what is left; what it took, for the log."""
    started = time.perf_counter()
    gc.unfreeze()
    collected = gc.collect()
    gc.freeze()
    return {"ms": (time.perf_counter() - started) * 1e3, "collected": collected, "frozen": gc.get_freeze_count()}


async def _keep_frozen(every: float) -> None:
    for wait in schedule(every, FIRST):
        await asyncio.sleep(wait)
        done = refreeze()  # on the loop: the collector holds the interpreter lock wherever it runs
        logger.info(
            "froze the heap: %d objects (collected %d, %.0f ms); next in %.0f s",
            done["frozen"], done["collected"], done["ms"], min(wait * 2, every),
        )


@asynccontextmanager
async def lifespan(app: Any = None) -> AsyncIterator[None]:
    """Freeze the heap every period for as long as the server runs (a ``SERVICES`` entry), and
    unfreeze it at the end, so that a server run inside another process (a test's) leaves its
    collector as it found it."""
    every = period()
    if every == 0:
        logger.info("%s=0: the heap is never frozen", PERIOD_VARIABLE)
        yield
        return
    task = asyncio.create_task(_keep_frozen(every), name="heap.freeze")
    try:
        yield
    finally:
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task
        gc.unfreeze()
