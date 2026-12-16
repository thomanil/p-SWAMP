"""The heap service (``pswamp_web/heap.py``): when it freezes, and that a refreeze reclaims what an
earlier freeze kept."""

from __future__ import annotations

import asyncio
import gc
import itertools
import weakref

import pytest

from pswamp_web import heap


@pytest.fixture(autouse=True)
def unfrozen():
    gc.unfreeze()
    yield
    gc.unfreeze()


def test_the_freezes_come_soon_then_back_off_to_the_period():
    assert list(itertools.islice(heap.schedule(600), 8)) == [30, 60, 120, 240, 480, 600, 600, 600]
    assert list(itertools.islice(heap.schedule(10), 3)) == [10, 10, 10]


def test_the_period_is_a_number_of_seconds(monkeypatch):
    monkeypatch.delenv(heap.PERIOD_VARIABLE, raising=False)
    assert heap.period() == heap.DEFAULT_PERIOD
    monkeypatch.setenv(heap.PERIOD_VARIABLE, "0")
    assert heap.period() == 0
    for wrong in ("-1", "soon", "nan"):
        monkeypatch.setenv(heap.PERIOD_VARIABLE, wrong)
        with pytest.raises(ValueError, match=heap.PERIOD_VARIABLE):
            heap.period()


class Node:
    pass


def test_a_refreeze_reclaims_a_cycle_an_earlier_freeze_kept():
    node = Node()
    node.self = node  # a cycle: only the collector frees it
    gone = weakref.ref(node)
    heap.refreeze()
    del node
    gc.collect()
    assert gone() is not None  # frozen: no collection looks at it
    done = heap.refreeze()
    # the count, not an equality: another thread may free a frozen object meanwhile
    assert gone() is None and done["frozen"] > 0 and gc.get_freeze_count() > 0


async def test_the_service_freezes_and_unfreezes_at_its_end(monkeypatch):
    monkeypatch.setattr(heap, "FIRST", 0.01)
    monkeypatch.setenv(heap.PERIOD_VARIABLE, "60")
    async with heap.lifespan():
        for _ in range(200):
            await asyncio.sleep(0.01)
            if gc.get_freeze_count():
                break
        assert gc.get_freeze_count() > 0
    assert gc.get_freeze_count() == 0


async def test_a_period_of_zero_never_freezes(monkeypatch):
    monkeypatch.setattr(heap, "FIRST", 0.01)
    monkeypatch.setenv(heap.PERIOD_VARIABLE, "0")
    async with heap.lifespan():
        await asyncio.sleep(0.05)
        assert gc.get_freeze_count() == 0
