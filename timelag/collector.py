"""Main collection loop: sample -> update history -> compute lag -> set gauges."""

from __future__ import annotations

import logging
import math
import re
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass

from timelag.exact import ExactLag, LaggingSeries
from timelag.history import HistoryStore
from timelag.lag import compute_lag
from timelag.metrics import ExporterMetrics
from timelag.sources.base import GroupTopicPartition, OffsetSource, SourceError

logger = logging.getLogger(__name__)

# Rough per-sample cost of a Sample NamedTuple in a deque (tuple + float + int).
_BYTES_PER_SAMPLE = 120


@dataclass(frozen=True, slots=True)
class CollectorSettings:
    """The subset of the exporter config the collector needs.

    Regexes are matched against the *whole* name (``re.fullmatch``), like
    Prometheus relabelling: ``orders`` matches only ``orders``; use ``orders.*``
    for a prefix.
    """

    sample_interval_seconds: float = 15.0
    history_window_seconds: float = 21_600.0
    skip_inactive_groups: bool = True
    group_include_regex: str = ".*"
    group_exclude_regex: str = "^(timelag-exporter-.*)$"
    topic_include_regex: str = ".*"


@dataclass(frozen=True, slots=True)
class NameFilters:
    """Group/topic filters from :class:`CollectorSettings` (``re.fullmatch``)."""

    group_include: re.Pattern[str]
    group_exclude: re.Pattern[str]
    topic_include: re.Pattern[str]

    @classmethod
    def from_settings(cls, settings: CollectorSettings) -> NameFilters:
        return cls(
            group_include=re.compile(settings.group_include_regex),
            group_exclude=re.compile(settings.group_exclude_regex),
            topic_include=re.compile(settings.topic_include_regex),
        )

    def group_ok(self, group: str) -> bool:
        return (
            self.group_include.fullmatch(group) is not None
            and self.group_exclude.fullmatch(group) is None
        )

    def topic_ok(self, topic: str) -> bool:
        return self.topic_include.fullmatch(topic) is not None


class Collector:
    def __init__(
        self,
        source: OffsetSource,
        settings: CollectorSettings,
        metrics: ExporterMetrics | None = None,
        *,
        wall_clock: Callable[[], float] = time.time,
        monotonic: Callable[[], float] = time.monotonic,
        exact: ExactLag | None = None,
    ) -> None:
        self._source = source
        self._exact = exact
        self._settings = settings
        self.metrics = metrics if metrics is not None else ExporterMetrics()
        self.history = HistoryStore(
            history_window_seconds=settings.history_window_seconds,
            sample_interval_seconds=settings.sample_interval_seconds,
        )
        self._wall = wall_clock
        self._mono = monotonic
        self._filters = NameFilters.from_settings(settings)
        # (group, topic, partition) -> (committed offset, wall ts when it last changed)
        self._commit_changes: dict[GroupTopicPartition, tuple[int, float]] = {}
        # Series whose committed offset was past the log in the previous successful
        # cycle; ahead_of_log is reported only when it holds two cycles in a row.
        self._ahead_last_cycle: set[GroupTopicPartition] = set()
        self._last_success: float | None = None
        self._logged_memory = False

        # Make the error counter visible at 0 before the first failure.
        self.metrics.scrape_errors.labels(source.name)
        if exact is not None:
            self.metrics.scrape_errors.labels("exact")

    # --- health ---------------------------------------------------------------

    def healthy(self) -> bool:
        """True if a cycle succeeded within the last 3 sample intervals."""
        if self._last_success is None:
            return False
        return self._mono() - self._last_success <= 3 * self._settings.sample_interval_seconds

    # --- one cycle --------------------------------------------------------------

    def run_once(self) -> bool:
        """Run one collection cycle. Returns False (and keeps history) on failure."""
        name = self._source.name
        started = self._mono()
        try:
            self._source.refresh()
        except SourceError as exc:
            self.metrics.scrape_duration.labels(name).observe(self._mono() - started)
            self.metrics.scrape_errors.labels(name).inc()
            logger.warning("collection cycle failed: %s", exc)
            return False
        except Exception:
            self.metrics.scrape_duration.labels(name).observe(self._mono() - started)
            self.metrics.scrape_errors.labels(name).inc()
            logger.exception("collection cycle failed with an unexpected error")
            return False
        self.metrics.scrape_duration.labels(name).observe(self._mono() - started)

        # One timestamp per cycle: when the scrape completed.
        ts = self._wall()
        try:
            emitted = self._process(ts)
        except Exception:
            self.metrics.scrape_errors.labels(name).inc()
            logger.exception("failed to process collected offsets")
            return False
        if self._exact is not None:
            self._run_exact(emitted, ts)

        self._last_success = self._mono()
        if not self._logged_memory:
            self._log_memory_estimate()
            self._logged_memory = True
        return True

    def _process(self, ts: float) -> list[LaggingSeries]:
        """Update history and gauges. Returns the series emitted with full lag values."""
        m = self.metrics
        latest = {
            k: v for k, v in self._source.latest_offsets().items() if self._filters.topic_ok(k[0])
        }
        result = self.history.update(latest, ts)
        for topic, partition in result.resets:
            m.history_resets.labels(topic, str(partition)).inc()

        committed = {
            k: v
            for k, v in self._source.committed_offsets().items()
            if self._filters.group_ok(k[0]) and self._filters.topic_ok(k[1])
        }
        consumers = self._source.active_consumers()

        for g in m.cycle_gauges:
            g.begin()

        group_max: dict[str, float] = {}
        emitted: list[LaggingSeries] = []
        ahead_now: set[GroupTopicPartition] = set()
        for key, offset in committed.items():
            group, topic, partition = key
            since_change = self._track_commit(key, offset, ts)

            if (topic, partition) not in latest:
                # Topic deleted or partition not reported this cycle: any history
                # left is stale, so don't extrapolate from it.
                continue
            res = compute_lag(self.history.get(topic, partition), offset, now=ts)
            if res.lag_seconds is None:
                continue

            labels = (group, topic, str(partition))
            # Stuck-consumer signal is emitted even for inactive groups. It needs two
            # consecutive cycles: with the metrics source, a committed offset and a
            # high watermark scraped moments apart (different brokers or shards) can
            # put a fast, healthy consumer "ahead" for one cycle; a stuck one stays.
            if res.ahead_of_log:
                ahead_now.add(key)
            confirmed = res.ahead_of_log and key in self._ahead_last_cycle
            m.committed_ahead_of_log.set(labels, 1.0 if confirmed else 0.0)

            # Unknown consumer count (group missing from the dict) is not "inactive".
            if self._settings.skip_inactive_groups and consumers.get(group) == 0:
                continue

            m.lag_seconds.set(labels, res.lag_seconds)
            m.offset_lag.set(labels, float(res.offset_lag))
            m.lag_truncated.set(labels, 1.0 if res.truncated else 0.0)
            m.seconds_since_commit_change.set(labels, since_change)
            group_max[group] = max(group_max.get(group, 0.0), res.lag_seconds)
            emitted.append(
                LaggingSeries(
                    labels=labels,
                    topic=topic,
                    partition=partition,
                    committed=offset,
                    offset_lag=res.offset_lag,
                    interpolated_lag=res.lag_seconds,
                )
            )

        for group, value in group_max.items():
            m.lag_seconds_max.set((group,), value)

        for g in m.cycle_gauges:
            g.end()

        # Forget commit tracking for series that disappeared.
        for key in self._commit_changes.keys() - committed.keys():
            del self._commit_changes[key]
        self._ahead_last_cycle = ahead_now
        return emitted

    def _run_exact(self, emitted: list[LaggingSeries], ts: float) -> None:
        # Exact mode is best effort: a failure never fails the cycle or health.
        assert self._exact is not None
        started = self._mono()
        try:
            self._exact.update(emitted, now=ts)
        except Exception:
            self.metrics.scrape_errors.labels("exact").inc()
            logger.exception("exact mode failed this cycle")
        finally:
            self.metrics.scrape_duration.labels("exact").observe(self._mono() - started)

    def _track_commit(self, key: GroupTopicPartition, offset: int, ts: float) -> float:
        prev = self._commit_changes.get(key)
        if prev is None or prev[0] != offset:
            self._commit_changes[key] = (offset, ts)
            return 0.0
        return max(0.0, ts - prev[1])

    def _log_memory_estimate(self) -> None:
        partitions = len(self.history)
        samples = self.history.estimated_max_samples(partitions)
        logger.info(
            "tracking %d partitions; history holds up to %d samples each "
            "(%d total, ~%.1f MiB when the window is full)",
            partitions,
            self.history.maxlen,
            samples,
            samples * _BYTES_PER_SAMPLE / (1024 * 1024),
        )

    # --- loop -------------------------------------------------------------------

    def run(self, stop: threading.Event) -> None:
        """Run cycles on a fixed, drift-corrected schedule until ``stop`` is set."""
        interval = self._settings.sample_interval_seconds
        next_at = self._mono()
        while not stop.is_set():
            self.run_once()
            next_at += interval
            now = self._mono()
            if next_at <= now:
                # Overran one or more slots: skip them rather than bursting to catch up.
                missed = math.floor((now - next_at) / interval) + 1
                logger.warning("collection cycle overran; skipping %d slot(s)", missed)
                next_at += missed * interval
            stop.wait(next_at - now)
