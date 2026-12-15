"""Prometheus metric definitions and the /metrics + /healthz HTTP server."""

from __future__ import annotations

import threading
from collections.abc import Callable, Iterable
from socketserver import ThreadingMixIn
from typing import Any
from wsgiref.simple_server import WSGIRequestHandler, WSGIServer, make_server

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, make_wsgi_app

PARTITION_LABELS = ("group", "topic", "partition")

LabelValues = tuple[str, ...]


class TrackedGauge:
    """A labelled gauge that drops series not set during the current cycle.

    Call :meth:`begin`, then :meth:`set` for every series that should exist,
    then :meth:`end`. Series that were live before but not set this cycle are
    removed, so a vanished group/partition never leaves a stale value behind.
    """

    def __init__(self, gauge: Gauge) -> None:
        self._gauge = gauge
        self._live: set[LabelValues] = set()
        self._seen: set[LabelValues] = set()

    def begin(self) -> None:
        self._seen = set()

    def set(self, labels: LabelValues, value: float) -> None:
        self._gauge.labels(*labels).set(value)
        self._seen.add(labels)

    def end(self) -> None:
        for labels in self._live - self._seen:
            self._gauge.remove(*labels)
        self._live = self._seen
        self._seen = set()

    @property
    def live(self) -> frozenset[LabelValues]:
        return frozenset(self._live)


class ExporterMetrics:
    """All exporter metrics, on a dedicated registry (no default process metrics)."""

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry if registry is not None else CollectorRegistry(auto_describe=True)
        r = self.registry

        def gauge(name: str, doc: str, labels: Iterable[str] = PARTITION_LABELS) -> TrackedGauge:
            return TrackedGauge(Gauge(name, doc, list(labels), registry=r))

        self.lag_seconds = gauge(
            "redpanda_consumer_group_lag_seconds",
            "Interpolated time lag: age of the oldest unconsumed message, in seconds.",
        )
        self.lag_seconds_max = gauge(
            "redpanda_consumer_group_lag_seconds_max",
            "Max of redpanda_consumer_group_lag_seconds over the group's partitions.",
            labels=("group",),
        )
        self.offset_lag = gauge(
            "redpanda_consumer_group_offset_lag",
            "Message lag: high watermark minus committed offset.",
        )
        self.lag_truncated = gauge(
            "redpanda_consumer_group_lag_truncated",
            "1 if the lag is older than the history window; lag_seconds is then a lower bound.",
        )
        self.committed_ahead_of_log = gauge(
            "redpanda_consumer_group_committed_ahead_of_log",
            "1 if the committed offset has been past the high watermark for 2 consecutive "
            "cycles (stuck consumer, e.g. topic recreated).",
        )
        self.seconds_since_commit_change = gauge(
            "redpanda_consumer_group_seconds_since_commit_change",
            "Seconds since the committed offset last moved, as observed by this exporter "
            "(counts from when the exporter first saw the series).",
        )
        self.lag_seconds_exact = gauge(
            "redpanda_consumer_group_lag_seconds_exact",
            "Exact mode: now minus the CreateTime of the record at the committed offset. "
            "Subject to producer clock skew.",
        )
        self.scrape_duration = Histogram(
            "timelag_scrape_duration_seconds",
            "Time spent fetching offsets from the source.",
            ["source"],
            registry=r,
        )
        self.scrape_errors = Counter(
            "timelag_scrape_errors_total",
            "Collection cycles that failed.",
            ["source"],
            registry=r,
        )
        self.history_resets = Counter(
            "timelag_history_resets_total",
            "Times a partition's history was cleared because its offset went backwards.",
            ["topic", "partition"],
            registry=r,
        )

    @property
    def cycle_gauges(self) -> tuple[TrackedGauge, ...]:
        """Gauges fully rewritten by every collection cycle (exact mode manages its own)."""
        return (
            self.lag_seconds,
            self.lag_seconds_max,
            self.offset_lag,
            self.lag_truncated,
            self.committed_ahead_of_log,
            self.seconds_since_commit_change,
        )


# --- HTTP server ------------------------------------------------------------------

WSGIApp = Callable[[dict[str, Any], Callable[..., Any]], Iterable[bytes]]


class _ThreadingWSGIServer(ThreadingMixIn, WSGIServer):
    daemon_threads = True


class _QuietHandler(WSGIRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:
        pass  # scrapes every few seconds would flood the log


def make_app(registry: CollectorRegistry, healthy: Callable[[], bool]) -> WSGIApp:
    metrics_app = make_wsgi_app(registry)

    def app(environ: dict[str, Any], start_response: Callable[..., Any]) -> Iterable[bytes]:
        path = environ.get("PATH_INFO", "")
        if path == "/metrics":
            return metrics_app(environ, start_response)  # type: ignore[no-any-return]
        if path == "/healthz":
            ok = healthy()
            start_response(
                "200 OK" if ok else "503 Service Unavailable",
                [("Content-Type", "text/plain; charset=utf-8")],
            )
            return [b"ok\n" if ok else b"unhealthy\n"]
        start_response("404 Not Found", [("Content-Type", "text/plain; charset=utf-8")])
        return [b"not found\n"]

    return app


class MetricsServer:
    """Serves /metrics and /healthz on a background thread."""

    def __init__(
        self,
        registry: CollectorRegistry,
        healthy: Callable[[], bool],
        port: int,
        host: str = "0.0.0.0",
    ) -> None:
        self._httpd = make_server(
            host,
            port,
            make_app(registry, healthy),
            server_class=_ThreadingWSGIServer,
            handler_class=_QuietHandler,
        )
        self._thread = threading.Thread(
            target=self._httpd.serve_forever, name="metrics-http", daemon=True
        )

    @property
    def port(self) -> int:
        return int(self._httpd.server_port)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        self._thread.join(timeout=5)
