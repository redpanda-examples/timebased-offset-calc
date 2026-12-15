"""End-to-end tests of the CLI, run as a real subprocess (no Redpanda needed)."""

from __future__ import annotations

import os
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import httpx
import pytest

FIXTURE = (Path(__file__).parent / "fixtures" / "public_metrics_sample.txt").read_bytes()


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def run_cli(*args: str, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "timelag", *args],
        capture_output=True,
        text=True,
        timeout=30,
        env={**os.environ, **(env or {})},
    )


@pytest.fixture
def fake_broker() -> Iterator[str]:
    """A tiny HTTP server that serves the captured /public_metrics fixture."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.end_headers()
            self.wfile.write(FIXTURE)

        def log_message(self, format: str, *args: object) -> None:
            pass

    httpd = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{httpd.server_port}/public_metrics"
    finally:
        httpd.shutdown()
        httpd.server_close()


def wait_for(url: str, status: int, timeout: float = 10.0) -> httpx.Response:
    deadline = time.monotonic() + timeout
    while True:
        try:
            resp = httpx.get(url, timeout=1)
            if resp.status_code == status:
                return resp
        except httpx.TransportError:
            pass
        if time.monotonic() > deadline:
            raise AssertionError(f"{url} did not return {status} within {timeout}s")
        time.sleep(0.1)


def start_exporter(env: dict[str, str]) -> subprocess.Popen[str]:
    return subprocess.Popen(
        [sys.executable, "-m", "timelag"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env={**os.environ, **env},
    )


# --- --check-config -----------------------------------------------------------------


def test_check_config_ok() -> None:
    result = run_cli("--config", "config.example.yaml", "--check-config")
    assert result.returncode == 0, result.stderr
    assert "configuration OK" in result.stdout


def test_check_config_invalid_exits_2() -> None:
    result = run_cli("--check-config", env={"TIMELAG_LISTEN_PORT": "0"})
    assert result.returncode == 2
    assert "invalid configuration" in result.stderr
    assert "listen_port" in result.stderr


def test_exact_mode_config_accepted() -> None:
    result = run_cli("--check-config", env={"TIMELAG_EXACT_MODE": "true"})
    assert result.returncode == 0, result.stderr


def test_exact_timeout_must_be_below_interval() -> None:
    result = run_cli(
        "--check-config",
        env={"TIMELAG_EXACT_MODE": "true", "TIMELAG_EXACT_TIMEOUT_SECONDS": "15"},
    )
    assert result.returncode == 2
    assert "exact_timeout_seconds must be < sample_interval_seconds" in result.stderr


# --- full run -----------------------------------------------------------------------


def test_serves_metrics_and_stops_on_sigterm(fake_broker: str) -> None:
    port = free_port()
    proc = start_exporter(
        {
            "TIMELAG_LISTEN_PORT": str(port),
            "TIMELAG_SAMPLE_INTERVAL_SECONDS": "1",
            "TIMELAG_HISTORY_WINDOW_SECONDS": "60",
            "TIMELAG_SKIP_INACTIVE_GROUPS": "false",
            "TIMELAG_METRICS_SOURCE__URLS": f'["{fake_broker}"]',
            "TIMELAG_LOG_FORMAT": "json",
        }
    )
    try:
        wait_for(f"http://127.0.0.1:{port}/healthz", 200)
        body = httpx.get(f"http://127.0.0.1:{port}/metrics").text
        assert (
            'redpanda_consumer_group_offset_lag{group="timelag-fixture-lagging",'
            'partition="1",topic="timelag-fixture-orders"} 30.0'
        ) in body
        assert "_created" not in body

        started = time.monotonic()
        proc.send_signal(signal.SIGTERM)
        _, stderr = proc.communicate(timeout=10)
        assert time.monotonic() - started < 5  # doesn't wait out a full cycle or more
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.communicate()
    assert proc.returncode == 0, stderr
    assert '"msg": "received SIGTERM, shutting down"' in stderr
    assert '"msg": "stopped"' in stderr


def test_unreachable_broker_keeps_running_but_unhealthy() -> None:
    port = free_port()
    dead = f"http://127.0.0.1:{free_port()}/public_metrics"
    proc = start_exporter(
        {
            "TIMELAG_LISTEN_PORT": str(port),
            "TIMELAG_SAMPLE_INTERVAL_SECONDS": "1",
            "TIMELAG_HISTORY_WINDOW_SECONDS": "60",
            "TIMELAG_METRICS_SOURCE__URLS": f'["{dead}"]',
            "TIMELAG_METRICS_SOURCE__TIMEOUT_SECONDS": "0.5",
        }
    )
    try:
        wait_for(f"http://127.0.0.1:{port}/healthz", 503)
        deadline = time.monotonic() + 10
        while True:
            body = httpx.get(f"http://127.0.0.1:{port}/metrics").text
            if 'timelag_scrape_errors_total{source="metrics"} 2.0' in body:
                break
            assert time.monotonic() < deadline, "error counter did not increase"
            time.sleep(0.2)
    finally:
        proc.send_signal(signal.SIGTERM)
        proc.communicate(timeout=10)
    assert proc.returncode == 0


def test_port_in_use_exits_1() -> None:
    with socket.socket() as s:
        s.bind(("0.0.0.0", 0))
        s.listen()
        port = s.getsockname()[1]
        result = run_cli(env={"TIMELAG_LISTEN_PORT": str(port)})
    assert result.returncode == 1
    assert f"cannot listen on port {port}" in result.stderr
