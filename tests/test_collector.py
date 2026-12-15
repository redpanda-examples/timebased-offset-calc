"""Tests for timelag.collector.Collector, driven by a scripted fake source and fake clocks."""

from __future__ import annotations

import logging
import threading
from dataclasses import dataclass, field

import pytest

from timelag.collector import Collector, CollectorSettings
from timelag.sources.base import GroupTopicPartition, SourceError, TopicPartition

INTERVAL = 30.0
T0 = 12 * 3600.0
G, T = "orders-svc", "orders"


@dataclass
class FakeSource:
    name: str = "fake"
    latest: dict[TopicPartition, int] = field(default_factory=dict)
    committed: dict[GroupTopicPartition, int] = field(default_factory=dict)
    consumers: dict[str, int] = field(default_factory=dict)
    fail_next: Exception | None = None
    refreshes: int = 0

    def refresh(self) -> None:
        self.refreshes += 1
        if self.fail_next is not None:
            exc, self.fail_next = self.fail_next, None
            raise exc

    def latest_offsets(self) -> dict[TopicPartition, int]:
        return dict(self.latest)

    def committed_offsets(self) -> dict[GroupTopicPartition, int]:
        return dict(self.committed)

    def active_consumers(self) -> dict[str, int]:
        return dict(self.consumers)

    def close(self) -> None:
        pass


class Clock:
    def __init__(self, start: float) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@dataclass
class Rig:
    source: FakeSource
    collector: Collector
    wall: Clock
    mono: Clock

    def cycle(self, latest: dict[TopicPartition, int] | None = None) -> bool:
        if latest is not None:
            self.source.latest = latest
        return self.collector.run_once()

    def tick(self, seconds: float = INTERVAL) -> None:
        self.wall.advance(seconds)
        self.mono.advance(seconds)

    def value(self, name: str, **labels: str) -> float | None:
        return self.collector.metrics.registry.get_sample_value(name, labels)


def make_rig(**overrides: object) -> Rig:
    settings = CollectorSettings(
        sample_interval_seconds=INTERVAL,
        history_window_seconds=3600.0,
        **overrides,  # type: ignore[arg-type]
    )
    source = FakeSource()
    wall, mono = Clock(T0), Clock(1000.0)
    return Rig(source, Collector(source, settings, wall_clock=wall, monotonic=mono), wall, mono)


def lbl(group: str = G, topic: str = T, partition: int = 0) -> dict[str, str]:
    return {"group": group, "topic": topic, "partition": str(partition)}


def run_worked_example(rig: Rig, committed: int = 10_300) -> None:
    rig.source.committed = {(G, T, 0): committed}
    for i, offset in enumerate([10_000, 10_600, 11_200, 11_800]):
        if i:
            rig.tick()
        assert rig.cycle({(T, 0): offset})


# --- worked example, end to end -------------------------------------------------


def test_worked_example_end_to_end() -> None:
    rig = make_rig()
    run_worked_example(rig)
    assert rig.value("redpanda_consumer_group_lag_seconds", **lbl()) == 75.0
    assert rig.value("redpanda_consumer_group_offset_lag", **lbl()) == 1_500
    assert rig.value("redpanda_consumer_group_lag_truncated", **lbl()) == 0
    assert rig.value("redpanda_consumer_group_committed_ahead_of_log", **lbl()) == 0
    assert rig.value("redpanda_consumer_group_lag_seconds_max", group=G) == 75.0


def test_group_max_over_partitions() -> None:
    rig = make_rig()
    rig.source.committed = {(G, T, 0): 100, (G, T, 1): 50}
    rig.cycle({(T, 0): 100, (T, 1): 0})
    rig.tick()
    rig.cycle({(T, 0): 200, (T, 1): 100})  # p1: message 50 written at T0+15
    rig.tick()
    rig.cycle({(T, 0): 300, (T, 1): 100})
    p0 = rig.value("redpanda_consumer_group_lag_seconds", **lbl(partition=0))
    p1 = rig.value("redpanda_consumer_group_lag_seconds", **lbl(partition=1))
    assert p0 == 60.0
    assert p1 == 45.0
    assert rig.value("redpanda_consumer_group_lag_seconds_max", group=G) == 60.0


def test_truncated_lag() -> None:
    rig = make_rig()
    rig.source.committed = {(G, T, 0): 5}
    rig.cycle({(T, 0): 100})
    rig.tick()
    rig.cycle({(T, 0): 200})
    assert rig.value("redpanda_consumer_group_lag_truncated", **lbl()) == 1
    assert rig.value("redpanda_consumer_group_lag_seconds", **lbl()) == INTERVAL


# --- inactive groups -------------------------------------------------------------


def test_inactive_group_skipped_but_ahead_of_log_still_emitted() -> None:
    rig = make_rig()
    rig.source.committed = {(G, T, 0): 500, ("idle", T, 0): 100}
    rig.source.consumers = {G: 0, "idle": 0}
    rig.cycle({(T, 0): 200})
    rig.tick()
    rig.cycle()  # second cycle confirms ahead_of_log

    # G is ahead of the log and inactive: only the stuck-consumer signal.
    assert rig.value("redpanda_consumer_group_committed_ahead_of_log", **lbl()) == 1
    assert rig.value("redpanda_consumer_group_lag_seconds", **lbl()) is None
    assert rig.value("redpanda_consumer_group_lag_seconds_max", group=G) is None
    # Inactive group that is merely behind still gets ahead_of_log=0, nothing else.
    assert rig.value("redpanda_consumer_group_committed_ahead_of_log", **lbl("idle")) == 0
    assert rig.value("redpanda_consumer_group_offset_lag", **lbl("idle")) is None


def test_unknown_consumer_count_is_not_inactive() -> None:
    rig = make_rig()
    rig.source.committed = {(G, T, 0): 100}
    rig.source.consumers = {}  # e.g. `group` metrics option disabled
    rig.cycle({(T, 0): 200})
    assert rig.value("redpanda_consumer_group_offset_lag", **lbl()) == 100


def test_skip_inactive_disabled_emits_everything() -> None:
    rig = make_rig(skip_inactive_groups=False)
    rig.source.committed = {(G, T, 0): 100}
    rig.source.consumers = {G: 0}
    rig.cycle({(T, 0): 200})
    assert rig.value("redpanda_consumer_group_offset_lag", **lbl()) == 100


def test_group_going_inactive_removes_its_lag_series() -> None:
    rig = make_rig()
    rig.source.committed = {(G, T, 0): 100}
    rig.source.consumers = {G: 2}
    rig.cycle({(T, 0): 200})
    assert rig.value("redpanda_consumer_group_lag_seconds", **lbl()) is not None
    rig.source.consumers = {G: 0}
    rig.tick()
    rig.cycle()
    assert rig.value("redpanda_consumer_group_lag_seconds", **lbl()) is None
    assert rig.value("redpanda_consumer_group_committed_ahead_of_log", **lbl()) == 0


# --- stale series removal ----------------------------------------------------------


def test_disappeared_group_series_removed() -> None:
    rig = make_rig()
    rig.source.committed = {(G, T, 0): 100, ("other", T, 0): 150}
    rig.cycle({(T, 0): 200})
    rig.source.committed = {(G, T, 0): 100}
    rig.tick()
    rig.cycle()
    for name in (
        "redpanda_consumer_group_lag_seconds",
        "redpanda_consumer_group_offset_lag",
        "redpanda_consumer_group_lag_truncated",
        "redpanda_consumer_group_committed_ahead_of_log",
        "redpanda_consumer_group_seconds_since_commit_change",
    ):
        assert rig.value(name, **lbl("other")) is None, name
        assert rig.value(name, **lbl()) is not None, name
    assert rig.value("redpanda_consumer_group_lag_seconds_max", group="other") is None


def test_deleted_topic_is_not_extrapolated_from_stale_history() -> None:
    rig = make_rig()
    rig.source.committed = {(G, T, 0): 100}
    rig.cycle({(T, 0): 200})
    rig.tick()
    rig.cycle({})  # topic gone from the source; group's committed offset lingers
    assert rig.value("redpanda_consumer_group_lag_seconds", **lbl()) is None
    assert rig.value("redpanda_consumer_group_committed_ahead_of_log", **lbl()) is None


def test_group_never_committed_on_partition_emits_nothing() -> None:
    rig = make_rig()
    rig.source.committed = {(G, T, 0): 100}
    rig.cycle({(T, 0): 200, (T, 1): 300})
    assert rig.value("redpanda_consumer_group_lag_seconds", **lbl(partition=1)) is None


# --- filters ---------------------------------------------------------------------


def test_exporter_own_groups_excluded_by_default() -> None:
    rig = make_rig()
    rig.source.committed = {("timelag-exporter-abc123", T, 0): 100}
    rig.cycle({(T, 0): 200})
    assert rig.value("redpanda_consumer_group_offset_lag", **lbl("timelag-exporter-abc123")) is None


def test_group_include_regex_is_full_match() -> None:
    rig = make_rig(group_include_regex="orders")
    rig.source.committed = {("orders", T, 0): 100, ("orders-svc", T, 0): 100}
    rig.cycle({(T, 0): 200})
    assert rig.value("redpanda_consumer_group_offset_lag", **lbl("orders")) == 100
    assert rig.value("redpanda_consumer_group_offset_lag", **lbl("orders-svc")) is None


def test_topic_include_regex_filters_history_and_groups() -> None:
    rig = make_rig(topic_include_regex="orders.*")
    rig.source.committed = {(G, T, 0): 100, (G, "audit", 0): 1}
    rig.cycle({(T, 0): 200, ("audit", 0): 5})
    assert ("audit", 0) not in rig.collector.history
    assert rig.value("redpanda_consumer_group_offset_lag", **lbl(topic="audit")) is None
    assert rig.value("redpanda_consumer_group_offset_lag", **lbl()) == 100


# --- seconds_since_commit_change -----------------------------------------------------


def test_seconds_since_commit_change() -> None:
    rig = make_rig()
    rig.source.committed = {(G, T, 0): 100}
    rig.cycle({(T, 0): 200})
    assert rig.value("redpanda_consumer_group_seconds_since_commit_change", **lbl()) == 0
    rig.tick()
    rig.cycle({(T, 0): 300})
    rig.tick()
    rig.cycle({(T, 0): 400})
    assert rig.value("redpanda_consumer_group_seconds_since_commit_change", **lbl()) == 60
    rig.source.committed = {(G, T, 0): 350}
    rig.tick()
    rig.cycle({(T, 0): 500})
    assert rig.value("redpanda_consumer_group_seconds_since_commit_change", **lbl()) == 0


# --- history resets ------------------------------------------------------------------


def test_offset_going_backwards_increments_reset_counter() -> None:
    rig = make_rig()
    rig.cycle({(T, 0): 1_000})
    rig.tick()
    rig.cycle({(T, 0): 3})
    assert rig.value("timelag_history_resets_total", topic=T, partition="0") == 1


def test_recreated_topic_gives_no_negative_or_huge_lag() -> None:
    rig = make_rig()
    rig.source.committed = {(G, T, 0): 9_500}
    for offset in (8_000, 9_000, 10_000):
        rig.cycle({(T, 0): offset})
        rig.tick()
    rig.cycle({(T, 0): 10})  # recreated
    assert rig.value("redpanda_consumer_group_committed_ahead_of_log", **lbl()) == 0
    assert rig.value("redpanda_consumer_group_lag_seconds", **lbl()) == 0
    rig.tick()
    rig.cycle({(T, 0): 12})  # still ahead: confirmed
    assert rig.value("redpanda_consumer_group_committed_ahead_of_log", **lbl()) == 1
    assert rig.value("redpanda_consumer_group_lag_seconds", **lbl()) == 0


# --- committed_ahead_of_log: two-cycle confirmation ------------------------------------

AHEAD = "redpanda_consumer_group_committed_ahead_of_log"


def test_one_cycle_timing_glitch_is_not_reported() -> None:
    # A fast consumer's commit read after a slightly older high watermark.
    rig = make_rig()
    rig.source.committed = {(G, T, 0): 1_000}
    rig.cycle({(T, 0): 1_000})
    rig.tick()
    rig.source.committed = {(G, T, 0): 1_020}
    rig.cycle({(T, 0): 1_000})  # glitch: committed 20 past the watermark
    assert rig.value(AHEAD, **lbl()) == 0
    rig.tick()
    rig.cycle({(T, 0): 1_030})  # next cycle lines up again
    assert rig.value(AHEAD, **lbl()) == 0


def test_persistent_ahead_is_reported_on_second_cycle_and_stays() -> None:
    rig = make_rig()
    rig.source.committed = {(G, T, 0): 50_000}
    values = []
    for offset in (10, 15, 20, 25):
        rig.cycle({(T, 0): offset})
        values.append(rig.value(AHEAD, **lbl()))
        rig.tick()
    assert values == [0, 1, 1, 1]


def test_ahead_clears_immediately_when_consumer_recovers() -> None:
    rig = make_rig()
    rig.source.committed = {(G, T, 0): 50_000}
    rig.cycle({(T, 0): 10})
    rig.tick()
    rig.cycle({(T, 0): 10})
    assert rig.value(AHEAD, **lbl()) == 1
    rig.source.committed = {(G, T, 0): 10}  # offsets reset to the new topic
    rig.tick()
    rig.cycle({(T, 0): 12})
    assert rig.value(AHEAD, **lbl()) == 0


def test_ahead_confirmation_is_per_series() -> None:
    rig = make_rig()
    rig.source.committed = {(G, T, 0): 500, ("other", T, 0): 100}
    rig.cycle({(T, 0): 200})  # only G is ahead
    rig.tick()
    rig.source.committed = {(G, T, 0): 500, ("other", T, 0): 300}
    rig.cycle({(T, 0): 200})  # now both are ahead; only G for 2 cycles
    assert rig.value(AHEAD, **lbl()) == 1
    assert rig.value(AHEAD, **lbl("other")) == 0


def test_series_that_disappears_must_be_confirmed_again() -> None:
    rig = make_rig()
    rig.source.committed = {(G, T, 0): 500}
    rig.cycle({(T, 0): 200})
    rig.tick()
    rig.cycle({})  # partition not reported this cycle
    rig.tick()
    rig.cycle({(T, 0): 200})
    assert rig.value(AHEAD, **lbl()) == 0  # streak was broken


def test_failed_cycle_does_not_break_confirmation() -> None:
    # A scrape failure is not evidence either way; the streak carries over.
    rig = make_rig()
    rig.source.committed = {(G, T, 0): 500}
    rig.cycle({(T, 0): 200})
    rig.tick()
    rig.source.fail_next = SourceError("down")
    assert not rig.cycle()
    rig.tick()
    rig.cycle({(T, 0): 200})
    assert rig.value(AHEAD, **lbl()) == 1


# --- failures & health ---------------------------------------------------------------


def test_not_healthy_before_first_cycle() -> None:
    assert not make_rig().collector.healthy()


def test_source_failure_counts_error_and_keeps_history() -> None:
    rig = make_rig()
    rig.source.committed = {(G, T, 0): 100}
    rig.cycle({(T, 0): 200})
    assert rig.value("timelag_scrape_errors_total", source="fake") == 0

    rig.source.fail_next = SourceError("scrape of http://rp-0:9644/public_metrics failed")
    rig.tick()
    assert not rig.cycle()
    assert rig.value("timelag_scrape_errors_total", source="fake") == 1
    assert len(rig.collector.history.get(T, 0)) == 1
    # Gauges keep their last value; nothing was rewritten or removed.
    assert rig.value("redpanda_consumer_group_offset_lag", **lbl()) == 100


def test_unexpected_exception_does_not_escape(caplog: pytest.LogCaptureFixture) -> None:
    rig = make_rig()
    rig.source.fail_next = RuntimeError("boom")
    with caplog.at_level(logging.ERROR, logger="timelag.collector"):
        assert not rig.cycle()
    assert rig.value("timelag_scrape_errors_total", source="fake") == 1
    assert "unexpected" in caplog.text


def test_healthz_degrades_after_three_missed_cycles() -> None:
    rig = make_rig()
    assert rig.cycle({(T, 0): 1})
    assert rig.collector.healthy()
    for _ in range(3):
        rig.tick()
        rig.source.fail_next = SourceError("down")
        rig.cycle()
    assert rig.collector.healthy()  # exactly 3 intervals: still within the limit
    rig.tick(1)
    assert not rig.collector.healthy()
    rig.cycle()  # recovers
    assert rig.collector.healthy()


def test_scrape_duration_observed_on_success_and_failure() -> None:
    rig = make_rig()
    rig.cycle({(T, 0): 1})
    rig.source.fail_next = SourceError("down")
    rig.cycle()
    assert rig.value("timelag_scrape_duration_seconds_count", source="fake") == 2


def test_memory_estimate_logged_once(caplog: pytest.LogCaptureFixture) -> None:
    rig = make_rig()
    with caplog.at_level(logging.INFO, logger="timelag.collector"):
        rig.cycle({(T, 0): 1, (T, 1): 1})
        rig.tick()
        rig.cycle()
    lines = [r.getMessage() for r in caplog.records if "tracking" in r.getMessage()]
    assert len(lines) == 1
    assert "tracking 2 partitions" in lines[0]
    assert "120 samples each" in lines[0]  # 3600 s / 30 s


# --- loop ------------------------------------------------------------------------------


def test_run_loop_cycles_until_stopped() -> None:
    source = FakeSource(latest={(T, 0): 1})
    collector = Collector(
        source, CollectorSettings(sample_interval_seconds=0.01, history_window_seconds=1.0)
    )
    stop = threading.Event()
    thread = threading.Thread(target=collector.run, args=(stop,))
    thread.start()
    try:
        deadline = threading.Event()
        for _ in range(200):
            if source.refreshes >= 3:
                break
            deadline.wait(0.01)
    finally:
        stop.set()
        thread.join(timeout=2)
    assert not thread.is_alive()
    assert source.refreshes >= 3


class FakeStopEvent(threading.Event):
    """Event whose wait() advances a fake monotonic clock instead of sleeping."""

    def __init__(self, mono: Clock) -> None:
        super().__init__()
        self._mono = mono

    def wait(self, timeout: float | None = None) -> bool:
        assert timeout is not None and timeout > 0
        self._mono.advance(timeout)
        return self.is_set()


def run_scheduled(cycle_seconds: float, cycles: int) -> tuple[list[float], Collector]:
    """Run the loop with each cycle taking `cycle_seconds`; return cycle start times."""
    mono = Clock(0.0)
    stop = FakeStopEvent(mono)
    starts: list[float] = []

    class TimedSource(FakeSource):
        def refresh(self) -> None:
            starts.append(mono.now)
            super().refresh()
            mono.advance(cycle_seconds)
            if self.refreshes >= cycles:
                stop.set()

    collector = Collector(
        TimedSource(latest={(T, 0): 1}),
        CollectorSettings(sample_interval_seconds=10.0, history_window_seconds=100.0),
        monotonic=mono,
    )
    collector.run(stop)
    return starts, collector


def test_run_loop_is_drift_corrected() -> None:
    # Cycles taking 3 s must start every 10 s, not every 13 s.
    starts, _ = run_scheduled(cycle_seconds=3.0, cycles=4)
    assert starts == [0.0, 10.0, 20.0, 30.0]


def test_run_loop_skips_overrun_slots(caplog: pytest.LogCaptureFixture) -> None:
    # A 25 s cycle on a 10 s schedule: the slots at 10 and 20 are skipped and the
    # next cycle starts on the 30 s slot (no burst of catch-up cycles).
    with caplog.at_level(logging.WARNING, logger="timelag.collector"):
        starts, _ = run_scheduled(cycle_seconds=25.0, cycles=3)
    assert starts == [0.0, 30.0, 60.0]
    assert "skipping 2 slot(s)" in caplog.text
