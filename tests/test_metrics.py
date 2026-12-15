"""Tests for timelag.metrics: tracked gauges and the HTTP server."""

from __future__ import annotations

from collections.abc import Iterator

import httpx
import pytest

from timelag.metrics import ExporterMetrics, MetricsServer


def test_tracked_gauge_removes_series_not_set_this_cycle() -> None:
    m = ExporterMetrics()
    g = m.offset_lag
    get = m.registry.get_sample_value
    name = "redpanda_consumer_group_offset_lag"
    a = {"group": "g", "topic": "t", "partition": "0"}
    b = {"group": "g", "topic": "t", "partition": "1"}

    g.begin()
    g.set(("g", "t", "0"), 5)
    g.set(("g", "t", "1"), 7)
    g.end()
    assert get(name, a) == 5
    assert get(name, b) == 7

    g.begin()
    g.set(("g", "t", "0"), 6)
    g.end()
    assert get(name, a) == 6
    assert get(name, b) is None
    assert g.live == {("g", "t", "0")}


def test_registry_has_no_default_process_metrics() -> None:
    names = {mf.name for mf in ExporterMetrics().registry.collect()}
    assert not any(n.startswith(("process_", "python_")) for n in names)
    assert "timelag_scrape_errors" in names


@pytest.fixture
def server() -> Iterator[tuple[MetricsServer, list[bool]]]:
    m = ExporterMetrics()
    m.offset_lag.begin()
    m.offset_lag.set(("g", "t", "0"), 42)
    m.offset_lag.end()
    health = [True]
    srv = MetricsServer(m.registry, lambda: health[0], port=0, host="127.0.0.1")
    srv.start()
    try:
        yield srv, health
    finally:
        srv.stop()


def test_metrics_endpoint(server: tuple[MetricsServer, list[bool]]) -> None:
    srv, _ = server
    resp = httpx.get(f"http://127.0.0.1:{srv.port}/metrics")
    assert resp.status_code == 200
    assert 'redpanda_consumer_group_offset_lag{group="g",partition="0",topic="t"} 42.0' in resp.text


def test_healthz_reflects_collector_health(server: tuple[MetricsServer, list[bool]]) -> None:
    srv, health = server
    assert httpx.get(f"http://127.0.0.1:{srv.port}/healthz").status_code == 200
    health[0] = False
    assert httpx.get(f"http://127.0.0.1:{srv.port}/healthz").status_code == 503


def test_unknown_path_is_404(server: tuple[MetricsServer, list[bool]]) -> None:
    srv, _ = server
    assert httpx.get(f"http://127.0.0.1:{srv.port}/").status_code == 404
