"""The demo's backend: the history it clears for each round, when the grid counts as settled, and a
round started end to end, with the whole server in-process over the sample grid and its simulation."""

from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone

import pytest

from pswamp_core.cim import SAMPLE_GRID, CimSettings, open_store, stage
from pswamp_models.common import AlarmEvent, AppIdentity
from pswamp_models.line_outage import LineOutageBody, LineOutageResult
from pswamp_models.pmu import PmuFrame, PmuHeader

T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)
APP = AppIdentity(name="islanding-detection", uuid="app-1")
SETTINGS = CimSettings(cim_path=SAMPLE_GRID)

needs_profiles = pytest.mark.skipif(not stage(SETTINGS).writable, reason="the CGMES vocabularies are not available to LazyCIM")


def fill(grid, frequencies: list[float]) -> None:
    header = PmuHeader(station=[f"s{i}" for i in range(len(frequencies))], channel=["f"] * len(frequencies),
                       measurement=["f"] * len(frequencies), units=["Hz"] * len(frequencies), data_rate=50.0)  # fmt: skip
    for k in range(50):
        grid.window.append(PmuFrame(mRID="t", timestamp=T0 + timedelta(seconds=k / 50), header=header, values=frequencies))


def alarm(uuid: str, kind: str) -> AlarmEvent:
    status = "Emergency" if kind == "init" else "OK"
    return AlarmEvent(timestamp=T0, alarm_uuid=uuid, app=APP, type=kind, status=status, message=kind)


# --- the history -------------------------------------------------------------


def test_a_cleared_alarm_does_not_come_back_when_its_module_closes_it():
    from grid_monitor.live import LiveGrid

    grid = LiveGrid()
    grid.handle(alarm("a1", "init"))
    grid.clear_history()
    assert grid.alarms.list() == []
    grid.handle(alarm("a1", "not_critical"))  # the module still held it open
    assert grid.alarms.list() == []
    grid.handle(alarm("a2", "init"))  # a new one is shown as ever
    assert [a.uuid for a in grid.alarms.list()] == ["a2"]


def test_clearing_the_history_forgets_the_outages_and_keeps_the_statuses():
    from grid_monitor.live import LiveGrid

    grid = LiveGrid()
    body = LineOutageBody(changes=[], disconnected=[], status="OK")
    grid.handle(LineOutageResult(timestamp=T0, app=AppIdentity(name="line-outage", uuid="o-1"), parameters={}, result=body))
    before = grid.outages
    fill(grid, [50.0, 50.1])
    generation = grid.window.generation
    grid.clear_history()
    assert grid.outages is not before and grid.outages.events == []
    assert grid.window.generation == generation + 1 and grid.window.appended == 0  # its views start over
    assert grid.window.header is not None  # the same layout
    assert [(s.app_name, s.status) for s in grid.statuses()] == [("line-outage", "OK")]


def test_the_grid_is_settled_when_streaming_with_no_alarm_open(monkeypatch):
    from grid_monitor.live import LiveGrid

    grid = LiveGrid()
    monkeypatch.setattr(grid, "_last_frame_at", time.time())  # streaming
    assert grid.settled()
    grid.handle(alarm("a1", "init"))
    assert not grid.settled()
    grid.handle(alarm("a1", "not_critical"))
    assert grid.settled()
    body = LineOutageBody(changes=[], disconnected=[], status="Alert")
    grid.handle(LineOutageResult(timestamp=T0, app=AppIdentity(name="line-outage", uuid="o-1"), parameters={}, result=body))
    assert grid.settled()  # a module's status alone, with no alarm, does not hold a round back
    monkeypatch.setattr(grid, "_last_frame_at", time.time() - 60)  # no frame for a minute
    assert not grid.settled()


# --- a round, end to end -----------------------------------------------------


@pytest.fixture
def server(monkeypatch):
    """The whole server, in-memory transport, the grid simulation running; a round settles fast."""
    monkeypatch.delenv("PSWAMP_TRANSPORT", raising=False)
    monkeypatch.delenv("PSWAMP_CIM_URL", raising=False)
    monkeypatch.delenv("GRID_MONITOR_SOURCES", raising=False)
    import demo.api
    from fastapi.testclient import TestClient

    import server as server_module

    monkeypatch.setattr(demo.api, "SETTLE_MIN_S", 0.5)
    monkeypatch.setattr(demo.api, "SETTLE_MAX_S", 30.0)
    with TestClient(server_module.app) as client:
        yield client
    open_store(SETTINGS).reset()


def start(client, driver: str, round_: str, timeout: float = 60.0):
    """POST /start, waiting while the grid loads (503) and the simulation starts (409, "not running")."""
    deadline = time.monotonic() + timeout
    while True:
        answer = client.post("/api/demo/start?client_id=301", json={"driver": driver, "round": round_})
        if not (answer.status_code == 503 or (answer.status_code == 409 and "not running" in answer.json()["detail"])):
            return answer
        assert time.monotonic() < deadline, "the grid or the simulation never started"
        time.sleep(0.2)


def receive_until(ws, until, timeout: float = 60.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        message = ws.receive_json()
        if until(message):
            return message
    raise AssertionError("no such message in time")


@needs_profiles
def test_a_round_is_prepared_for_its_driver_and_the_latest_start_drives(server):
    from grid_monitor.live import LIVE

    with server.websocket_connect("/api/demo/ws?client_id=301") as ws:
        assert ws.receive_json() == {"type": "state", "driver": None, "round": None, "phase": "idle", "since": None}
        assert start(server, "page-a", "a1").json()["applied"] == "start"
        assert receive_until(ws, lambda m: m["phase"] == "preparing")["driver"] == "page-a"
        LIVE.handle(alarm("left-over", "not_critical"))  # an alarm of the last round, closed
        ready = receive_until(ws, lambda m: m["phase"] == "ready")
        assert (ready["driver"], ready["round"]) == ("page-a", "a1")
        assert LIVE.alarms.list() == []  # the round starts with no alarm

        assert start(server, "page-a", "a2").status_code == 200  # its next round: a ready of its own
        assert receive_until(ws, lambda m: m["round"] == "a2")["phase"] == "preparing"
        assert receive_until(ws, lambda m: m["phase"] == "ready")["round"] == "a2"

        assert start(server, "page-b", "b1").status_code == 200  # another page takes over
        assert receive_until(ws, lambda m: m["driver"] == "page-b")["phase"] == "preparing"
        assert receive_until(ws, lambda m: m["phase"] == "ready")["driver"] == "page-b"


def test_a_start_names_its_driver(server):
    assert server.post("/api/demo/start?client_id=301", json={"round": "r"}).status_code == 422
    assert server.post("/api/demo/start?client_id=301", json={"driver": "", "round": "r"}).status_code == 422
    assert server.post("/api/demo/start?client_id=301", json={"driver": "d"}).status_code == 422
