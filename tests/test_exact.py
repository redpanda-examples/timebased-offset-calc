"""Tests for exact mode: ExactLag logic, the Kafka record fetcher, collector wiring."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Any

import pytest

from timelag.collector import Collector, CollectorSettings
from timelag.exact import (
    RETRY_AFTER_CYCLES,
    ExactLag,
    KafkaRecordFetcher,
    LaggingSeries,
    RecordKey,
    _rounds,
    build_consumer_config,
    exporter_group_id,
)
from timelag.metrics import ExporterMetrics

EXACT = "redpanda_consumer_group_lag_seconds_exact"
NOW = 1_000.0


@dataclass
class FakeFetcher:
    timestamps: dict[RecordKey, float] = field(default_factory=dict)
    calls: list[list[RecordKey]] = field(default_factory=list)
    fail: Exception | None = None
    closed: bool = False

    def fetch_timestamps(self, keys: Sequence[RecordKey], timeout: float) -> dict[RecordKey, float]:
        self.calls.append(list(keys))
        if self.fail is not None:
            raise self.fail
        return {k: self.timestamps[k] for k in keys if k in self.timestamps}

    def close(self) -> None:
        self.closed = True


def series(
    group: str = "g",
    topic: str = "t",
    partition: int = 0,
    committed: int = 100,
    offset_lag: int = 10,
    interpolated: float = 30.0,
) -> LaggingSeries:
    return LaggingSeries(
        labels=(group, topic, str(partition)),
        topic=topic,
        partition=partition,
        committed=committed,
        offset_lag=offset_lag,
        interpolated_lag=interpolated,
    )


def make_exact(fetcher: FakeFetcher, max_fetches: int = 200) -> tuple[ExactLag, ExporterMetrics]:
    m = ExporterMetrics()
    return (
        ExactLag(
            fetcher, m.lag_seconds_exact, max_fetches_per_cycle=max_fetches, timeout_seconds=1
        ),
        m,
    )


def value(m: ExporterMetrics, group: str = "g", topic: str = "t", partition: str = "0") -> Any:
    return m.registry.get_sample_value(
        EXACT, {"group": group, "topic": topic, "partition": partition}
    )


# --- ExactLag ---------------------------------------------------------------------------


def test_exact_lag_is_now_minus_record_timestamp() -> None:
    exact, m = make_exact(FakeFetcher({("t", 0, 100): NOW - 42.5}))
    exact.update([series()], now=NOW)
    assert value(m) == 42.5


def test_caught_up_series_report_zero_without_fetching() -> None:
    fetcher = FakeFetcher()
    exact, m = make_exact(fetcher)
    exact.update([series(offset_lag=0)], now=NOW)
    assert value(m) == 0.0
    assert fetcher.calls == []


def test_cached_timestamp_reused_while_committed_offset_unchanged() -> None:
    fetcher = FakeFetcher({("t", 0, 100): NOW - 10})
    exact, m = make_exact(fetcher)
    exact.update([series()], now=NOW)
    exact.update([series()], now=NOW + 15)
    assert value(m) == 25.0  # grows with time, no refetch
    assert len(fetcher.calls) == 1


def test_new_committed_offset_is_fetched() -> None:
    fetcher = FakeFetcher({("t", 0, 100): NOW - 10, ("t", 0, 150): NOW - 4})
    exact, m = make_exact(fetcher)
    exact.update([series(committed=100)], now=NOW)
    exact.update([series(committed=150)], now=NOW)
    assert value(m) == 4.0
    assert fetcher.calls == [[("t", 0, 100)], [("t", 0, 150)]]


def test_groups_sharing_an_offset_share_one_fetch() -> None:
    fetcher = FakeFetcher({("t", 0, 100): NOW - 7})
    exact, m = make_exact(fetcher)
    exact.update([series("a"), series("b")], now=NOW)
    assert fetcher.calls == [[("t", 0, 100)]]
    assert value(m, "a") == value(m, "b") == 7.0


def test_budget_prioritises_largest_interpolated_lag() -> None:
    ts = {("t", p, 100): NOW - 1 for p in range(5)}
    fetcher = FakeFetcher(ts)
    exact, m = make_exact(fetcher, max_fetches=2)
    lags = {0: 5.0, 1: 500.0, 2: 50.0, 3: 1.0, 4: 300.0}
    batch = [series(partition=p, interpolated=lag) for p, lag in lags.items()]
    assert exact.update(batch, now=NOW) == 2
    assert fetcher.calls[0] == [("t", 1, 100), ("t", 4, 100)]
    # Unfetched series have no exact value yet (no stale or guessed value).
    assert value(m, partition="0") is None
    # The rest are fetched on later cycles.
    exact.update(batch, now=NOW)
    assert fetcher.calls[1] == [("t", 2, 100), ("t", 0, 100)]


def test_failed_fetch_is_not_retried_every_cycle() -> None:
    fetcher = FakeFetcher({("t", 1, 100): NOW - 3})  # partition 0 always fails
    exact, m = make_exact(fetcher, max_fetches=1)
    stuck = series(partition=0, interpolated=9_999.0)  # highest priority
    healthy = series(partition=1, interpolated=10.0)

    exact.update([stuck, healthy], now=NOW)
    assert fetcher.calls[-1] == [("t", 0, 100)]
    exact.update([stuck, healthy], now=NOW)
    assert fetcher.calls[-1] == [("t", 1, 100)]  # stuck key backs off
    assert value(m, partition="1") == 3.0

    for _ in range(RETRY_AFTER_CYCLES - 2):
        exact.update([stuck, healthy], now=NOW)
    assert len(fetcher.calls) == 2  # nothing left to fetch meanwhile
    exact.update([stuck, healthy], now=NOW)
    assert fetcher.calls[-1] == [("t", 0, 100)]  # retried after the back-off


def test_series_removed_when_it_disappears() -> None:
    fetcher = FakeFetcher({("t", 0, 100): NOW - 1, ("t", 1, 100): NOW - 1})
    exact, m = make_exact(fetcher)
    exact.update([series(partition=0), series(partition=1)], now=NOW)
    exact.update([series(partition=0)], now=NOW)
    assert value(m, partition="1") is None
    assert value(m, partition="0") == 1.0


def test_negative_lag_from_producer_clock_skew_clamped() -> None:
    exact, m = make_exact(FakeFetcher({("t", 0, 100): NOW + 30}))
    exact.update([series()], now=NOW)
    assert value(m) == 0.0


def test_close_closes_fetcher() -> None:
    fetcher = FakeFetcher()
    exact, _ = make_exact(fetcher)
    exact.close()
    assert fetcher.closed


# --- consumer config & rounds -------------------------------------------------------------


def test_exporter_group_ids_are_unique_and_excluded_by_default() -> None:
    a, b = exporter_group_id(), exporter_group_id()
    assert a != b
    assert a.startswith("timelag-exporter-")


def test_consumer_config_never_commits() -> None:
    conf = build_consumer_config({"bootstrap.servers": "rp:9092", "sasl.password": "p"}, "gid")
    assert conf["group.id"] == "gid"
    assert conf["enable.auto.commit"] is False
    assert conf["enable.auto.offset.store"] is False
    assert conf["auto.offset.reset"] == "error"
    assert conf["isolation.level"] == "read_uncommitted"
    assert conf["fetch.queue.backoff.ms"] == 10  # else ~1 s per extra offset on a partition
    assert conf["sasl.password"] == "p"  # connection settings carried over


def test_rounds_put_each_partition_once_per_round() -> None:
    keys: list[RecordKey] = [("t", 0, 1), ("t", 0, 5), ("t", 1, 2), ("t", 0, 9), ("u", 0, 3)]
    rounds = _rounds(keys)
    assert rounds == [[("t", 0, 1), ("t", 1, 2), ("u", 0, 3)], [("t", 0, 5)], [("t", 0, 9)]]
    for r in rounds:
        assert len({(t, p) for t, p, _ in r}) == len(r)


# --- KafkaRecordFetcher with a fake consumer --------------------------------------------

pytest.importorskip("confluent_kafka")

from confluent_kafka import (  # noqa: E402
    TIMESTAMP_CREATE_TIME,
    TIMESTAMP_NOT_AVAILABLE,
    KafkaError,
)


@dataclass
class FakeMsg:
    _topic: str
    _partition: int
    _offset: int | None = None
    _ts: tuple[int, int] = (TIMESTAMP_CREATE_TIME, 0)
    _error: KafkaError | None = None

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int | None:
        return self._offset

    def timestamp(self) -> tuple[int, int]:
        return self._ts

    def error(self) -> KafkaError | None:
        return self._error


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


@dataclass
class FakeConsumer:
    """Serves `log[(topic, partition)]` = list of (offset, ts_ms) records."""

    log: dict[tuple[str, int], list[tuple[int, int]]] = field(default_factory=dict)
    errors: dict[tuple[str, int], int] = field(default_factory=dict)
    clock: FakeClock | None = None
    events: list[str] = field(default_factory=list)
    assigned: dict[tuple[str, int], int] = field(default_factory=dict)
    paused: set[tuple[str, int]] = field(default_factory=set)
    committed: bool = False

    def assign(self, tps: list[Any]) -> None:
        # Like librdkafka, pause state survives unassign()/assign().
        self.assigned = {(tp.topic, tp.partition): tp.offset for tp in tps}
        self.events.append(f"assign:{sorted(self.assigned)}")

    def unassign(self) -> None:
        self.assigned = {}
        self.events.append("unassign")

    def pause(self, tps: list[Any]) -> None:
        self.paused |= {(tp.topic, tp.partition) for tp in tps}

    def resume(self, tps: list[Any]) -> None:
        self.paused -= {(tp.topic, tp.partition) for tp in tps}

    def consume(self, num_messages: int, timeout: float) -> list[FakeMsg]:
        out: list[FakeMsg] = []
        for tp, start in self.assigned.items():
            if tp in self.paused:
                continue
            if tp in self.errors:
                out.append(FakeMsg(*tp, _error=KafkaError(self.errors[tp])))
                continue
            later = [(o, ts) for o, ts in self.log.get(tp, []) if o >= start]
            if later:
                o, ts = later[0]
                out.append(FakeMsg(*tp, _offset=o, _ts=(TIMESTAMP_CREATE_TIME, ts)))
            else:
                out.append(FakeMsg(*tp, _error=KafkaError(KafkaError._PARTITION_EOF)))
        if not out and self.clock is not None:
            self.clock.now += timeout  # nothing to deliver: the wait elapses
        return out[:num_messages]

    def commit(self, *args: Any, **kwargs: Any) -> None:
        self.committed = True

    def close(self) -> None:
        self.events.append("close")


def make_fetcher(consumer: FakeConsumer) -> KafkaRecordFetcher:
    clock = consumer.clock or FakeClock()
    consumer.clock = clock
    return KafkaRecordFetcher({}, consumer=consumer, clock=clock)


def test_fetcher_reads_timestamp_at_offset() -> None:
    consumer = FakeConsumer(log={("t", 0): [(99, 1_000), (100, 2_500), (101, 3_000)]})
    out = make_fetcher(consumer).fetch_timestamps([("t", 0, 100)], timeout=1)
    assert out == {("t", 0, 100): 2.5}
    assert consumer.events[-1] == "unassign"
    assert not consumer.committed


def test_fetcher_uses_first_record_after_a_gap() -> None:
    # Offset 100 compacted away (or a transaction marker): 103 is the oldest unconsumed.
    consumer = FakeConsumer(log={("t", 0): [(99, 1_000), (103, 4_000)]})
    out = make_fetcher(consumer).fetch_timestamps([("t", 0, 100)], timeout=1)
    assert out == {("t", 0, 100): 4.0}


def test_fetcher_handles_several_offsets_on_one_partition() -> None:
    consumer = FakeConsumer(log={("t", 0): [(10, 1_000), (20, 2_000)], ("t", 1): [(5, 500)]})
    out = make_fetcher(consumer).fetch_timestamps(
        [("t", 0, 10), ("t", 0, 20), ("t", 1, 5)], timeout=1
    )
    assert out == {("t", 0, 10): 1.0, ("t", 0, 20): 2.0, ("t", 1, 5): 0.5}
    assert sum(e.startswith("assign") for e in consumer.events) == 2
    assert consumer.paused == set()  # nothing left paused for the next round or cycle


def test_fetcher_skips_errors_and_eof() -> None:
    consumer = FakeConsumer(
        log={("t", 0): [(100, 1_000)], ("t", 1): []},
        errors={("t", 2): KafkaError.OFFSET_OUT_OF_RANGE},
    )
    out = make_fetcher(consumer).fetch_timestamps(
        [("t", 0, 100), ("t", 1, 50), ("t", 2, 7)], timeout=1
    )
    assert out == {("t", 0, 100): 1.0}


def test_fetcher_skips_records_without_timestamp() -> None:
    class NoTsConsumer(FakeConsumer):
        def consume(self, num_messages: int, timeout: float) -> list[FakeMsg]:
            msgs = super().consume(num_messages, timeout)
            for m in msgs:
                if m._error is None:
                    m._ts = (TIMESTAMP_NOT_AVAILABLE, -1)
            return msgs

    out = make_fetcher(NoTsConsumer(log={("t", 0): [(1, 0)]})).fetch_timestamps(
        [("t", 0, 1)], timeout=1
    )
    assert out == {}


def test_fetcher_stops_at_deadline() -> None:
    class SilentConsumer(FakeConsumer):
        def consume(self, num_messages: int, timeout: float) -> list[FakeMsg]:
            assert self.clock is not None
            self.clock.now += timeout
            return []

    consumer = SilentConsumer()
    fetcher = make_fetcher(consumer)
    assert fetcher.fetch_timestamps([("t", 0, 1), ("t", 0, 2)], timeout=2) == {}
    assert consumer.clock is not None
    assert consumer.clock.now == pytest.approx(2.0)
    assert consumer.events[-1] == "unassign"


# --- collector wiring -----------------------------------------------------------------


@dataclass
class Source:
    name: str = "fake"
    latest: dict[tuple[str, int], int] = field(default_factory=dict)
    committed: dict[tuple[str, str, int], int] = field(default_factory=dict)

    def refresh(self) -> None:
        pass

    def latest_offsets(self) -> dict[tuple[str, int], int]:
        return dict(self.latest)

    def committed_offsets(self) -> dict[tuple[str, str, int], int]:
        return dict(self.committed)

    def active_consumers(self) -> dict[str, int]:
        return {}

    def close(self) -> None:
        pass


def make_collector(fetcher: FakeFetcher, source: Source) -> tuple[Collector, ExporterMetrics]:
    m = ExporterMetrics()
    exact = ExactLag(fetcher, m.lag_seconds_exact, max_fetches_per_cycle=10, timeout_seconds=1)
    wall = iter([NOW, NOW + 30, NOW + 60])
    c = Collector(
        source,
        CollectorSettings(sample_interval_seconds=30, history_window_seconds=600),
        m,
        wall_clock=lambda: next(wall),
        exact=exact,
    )
    return c, m


def test_collector_publishes_exact_next_to_interpolated() -> None:
    source = Source(latest={("t", 0): 200}, committed={("g", "t", 0): 100})
    fetcher = FakeFetcher({("t", 0, 100): NOW - 50})
    c, m = make_collector(fetcher, source)
    assert c.run_once()
    assert value(m) == 50.0
    labels = {"group": "g", "topic": "t", "partition": "0"}
    assert m.registry.get_sample_value("redpanda_consumer_group_lag_seconds", labels) is not None
    assert m.registry.get_sample_value("timelag_scrape_errors_total", {"source": "exact"}) == 0
    assert (
        m.registry.get_sample_value("timelag_scrape_duration_seconds_count", {"source": "exact"})
        == 1
    )


def test_exact_failure_does_not_fail_cycle_or_health() -> None:
    source = Source(latest={("t", 0): 200}, committed={("g", "t", 0): 100})
    fetcher = FakeFetcher(fail=RuntimeError("broker gone"))
    c, m = make_collector(fetcher, source)
    assert c.run_once()
    assert c.healthy()
    assert m.registry.get_sample_value("timelag_scrape_errors_total", {"source": "exact"}) == 1
    assert m.registry.get_sample_value("timelag_scrape_errors_total", {"source": "fake"}) == 0
