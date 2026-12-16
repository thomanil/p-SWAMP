"""``<APP>_RUNS``: where an app's client runs are read, by ``run_registry`` and ``serve_pipeline``."""

import pytest
import shared


def test_runs_are_read_in_the_server_unless_told_otherwise(monkeypatch):
    monkeypatch.delenv("PMU_TEST_STREAMER_RUNS", raising=False)
    assert shared.runs_where("pmu-test-streamer") == "server"
    monkeypatch.setenv("PMU_TEST_STREAMER_RUNS", " Workers ")
    assert shared.runs_where("pmu-test-streamer") == "workers"


@pytest.mark.parametrize("value", ["worker", "kafka", "1"])
def test_anything_else_stops_the_server(monkeypatch, value):
    monkeypatch.setenv("PMU_TEST_STREAMER_RUNS", value)
    with pytest.raises(ValueError, match="PMU_TEST_STREAMER_RUNS must be one of server, workers"):
        shared.runs_where("pmu-test-streamer")
    with pytest.raises(ValueError, match="PMU_TEST_STREAMER_RUNS"):
        shared.run_registry(shared.app_pipeline("pmu-test-streamer"))
