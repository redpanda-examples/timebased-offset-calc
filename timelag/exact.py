"""Exact mode: read the record at each lagging group's committed offset.

For every (group, topic, partition) with ``offset_lag > 0``, the exporter reads
the first record at or after the committed offset ``C`` (the oldest unconsumed
message) and reports ``now - record.timestamp`` as
``redpanda_consumer_group_lag_seconds_exact``, next to the interpolated value.

Caveats:
- Record timestamps are usually ``CreateTime``, set by the producer, so producer
  clock skew shows up directly in the exact value. Topics with
  ``message.timestamp.type=LogAppendTime`` use the broker's clock instead.
  Negative values (producer clock ahead) are clamped to 0.
- Read-only: a dedicated consumer with a unique ``group.id``
  (``timelag-exporter-<uuid>``), ``assign()`` instead of ``subscribe()``, no
  auto-commit and no commit calls, so it never joins or touches customer groups.
"""

from __future__ import annotations

import logging
import time
import uuid
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

from timelag.metrics import TrackedGauge

logger = logging.getLogger(__name__)

RecordKey = tuple[str, int, int]  # (topic, partition, offset)

# A key whose fetch failed (e.g. offset already deleted by retention) is not
# retried for this many cycles, so it can't take the budget every cycle.
RETRY_AFTER_CYCLES = 10


class RecordFetcher(Protocol):
    def fetch_timestamps(self, keys: Sequence[RecordKey], timeout: float) -> dict[RecordKey, float]:
        """Timestamp (seconds) of the first record at or after each offset.

        Keys that fail or time out are left out of the result.
        """
        ...

    def close(self) -> None: ...


@dataclass(frozen=True, slots=True)
class LaggingSeries:
    """One emitted (group, topic, partition) series, as the collector computed it."""

    labels: tuple[str, str, str]
    topic: str
    partition: int
    committed: int
    offset_lag: int
    interpolated_lag: float


class ExactLag:
    """Maintains ``lag_seconds_exact`` with a bounded number of fetches per cycle."""

    def __init__(
        self,
        fetcher: RecordFetcher,
        gauge: TrackedGauge,
        *,
        max_fetches_per_cycle: int,
        timeout_seconds: float,
    ) -> None:
        self._fetcher = fetcher
        self._gauge = gauge
        self._max_fetches = max_fetches_per_cycle
        self._timeout = timeout_seconds
        self._timestamps: dict[RecordKey, float] = {}
        self._failed_at: dict[RecordKey, int] = {}
        self._cycle = 0

    def update(self, series: Iterable[LaggingSeries], now: float) -> int:
        """Fetch what's missing (within budget) and set the gauge. Returns fetches made."""
        self._cycle += 1
        series = list(series)

        # Priority per record key: the largest interpolated lag among its series.
        priority: dict[RecordKey, float] = {}
        for s in series:
            if s.offset_lag > 0:
                key = (s.topic, s.partition, s.committed)
                priority[key] = max(priority.get(key, 0.0), s.interpolated_lag)

        missing = [
            k
            for k in priority
            if k not in self._timestamps
            and self._cycle - self._failed_at.get(k, -RETRY_AFTER_CYCLES) >= RETRY_AFTER_CYCLES
        ]
        missing.sort(key=lambda k: priority[k], reverse=True)
        batch = missing[: self._max_fetches]
        if len(missing) > len(batch):
            logger.debug(
                "exact mode: %d records to fetch, budget %d; the rest wait",
                len(missing),
                self._max_fetches,
            )

        if batch:
            fetched = self._fetcher.fetch_timestamps(batch, self._timeout)
            self._timestamps.update(fetched)
            for key in batch:
                if key in fetched:
                    self._failed_at.pop(key, None)
                else:
                    self._failed_at[key] = self._cycle

        # Only keep what current series still point at.
        self._timestamps = {k: v for k, v in self._timestamps.items() if k in priority}
        self._failed_at = {k: v for k, v in self._failed_at.items() if k in priority}

        self._gauge.begin()
        for s in series:
            if s.offset_lag <= 0:
                self._gauge.set(s.labels, 0.0)  # caught up (or ahead): no unconsumed record
                continue
            ts = self._timestamps.get((s.topic, s.partition, s.committed))
            if ts is not None:
                self._gauge.set(s.labels, max(0.0, now - ts))
        self._gauge.end()
        return len(batch)

    def close(self) -> None:
        self._fetcher.close()


# --- Kafka implementation -------------------------------------------------------------


def exporter_group_id() -> str:
    return f"timelag-exporter-{uuid.uuid4()}"


def build_consumer_config(client_config: dict[str, Any], group_id: str) -> dict[str, Any]:
    """Consumer config for exact mode. Contains secrets: never log it."""
    conf = {k: v for k, v in client_config.items()}
    conf.update(
        {
            "group.id": group_id,
            # Never commit, never store offsets: the consumer only reads.
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            # Offset gone (retention): report an error and skip, don't jump elsewhere.
            "auto.offset.reset": "error",
            "enable.partition.eof": True,
            # Don't block behind open transactions at the last stable offset.
            "isolation.level": "read_uncommitted",
            # We need one record per partition: keep fetches and prefetching tiny.
            # (A record larger than this is still returned whole.)
            "max.partition.fetch.bytes": 1024,
            "queued.min.messages": 1,
            "queued.max.messages.kbytes": 1024,
            "fetch.wait.max.ms": 100,
            # With queued.min.messages=1 the local queue is "full" after one record,
            # and librdkafka then waits fetch.queue.backoff.ms (default 1000 ms, since
            # 2.4) before fetching that partition again: each further offset on the same
            # partition would cost ~1 s. Measured: 1.0 s -> 0.01 s.
            "fetch.queue.backoff.ms": 10,
        }
    )
    return conf


def _rounds(keys: Sequence[RecordKey]) -> list[list[RecordKey]]:
    """Split keys so each round has at most one offset per partition."""
    rounds: list[list[RecordKey]] = []
    seen_in_round: list[set[tuple[str, int]]] = []
    for key in keys:
        tp = (key[0], key[1])
        for i, seen in enumerate(seen_in_round):
            if tp not in seen:
                seen.add(tp)
                rounds[i].append(key)
                break
        else:
            rounds.append([key])
            seen_in_round.append({tp})
    return rounds


class KafkaRecordFetcher:
    """Reads single records with a dedicated, never-committing consumer."""

    def __init__(
        self,
        consumer_config: dict[str, Any],
        *,
        consumer: Any | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        try:
            from confluent_kafka import (
                TIMESTAMP_NOT_AVAILABLE,
                Consumer,
                KafkaError,
                TopicPartition,
            )
        except ImportError:
            raise RuntimeError(
                "exact_mode requires the kafka extra: pip install 'timelag[kafka]'"
            ) from None
        self._TP = TopicPartition
        self._EOF = int(KafkaError._PARTITION_EOF)
        self._TS_NONE = int(TIMESTAMP_NOT_AVAILABLE)
        self._consumer = consumer if consumer is not None else Consumer(consumer_config)
        self._clock = clock

    def fetch_timestamps(self, keys: Sequence[RecordKey], timeout: float) -> dict[RecordKey, float]:
        deadline = self._clock() + timeout
        out: dict[RecordKey, float] = {}
        for batch in _rounds(keys):
            if self._clock() >= deadline:
                break
            self._fetch_round(batch, deadline, out)
        return out

    def _fetch_round(
        self, batch: list[RecordKey], deadline: float, out: dict[RecordKey, float]
    ) -> None:
        pending = {(t, p): off for t, p, off in batch}
        paused: list[Any] = []
        self._consumer.assign([self._TP(t, p, off) for t, p, off in batch])
        try:
            while pending:
                remaining = deadline - self._clock()
                if remaining <= 0:
                    logger.debug("exact mode: %d fetches timed out", len(pending))
                    break
                for msg in self._consumer.consume(len(pending), min(remaining, 0.5)):
                    tp = (msg.topic(), msg.partition())
                    if tp not in pending:
                        continue
                    err = msg.error()
                    if err is not None:
                        if err.code() != self._EOF:
                            logger.debug(
                                "exact mode: fetch %s[%d]@%d failed: %s",
                                tp[0],
                                tp[1],
                                pending[tp],
                                err.name(),
                            )
                        del pending[tp]  # EOF: nothing at/after C (e.g. race)
                        continue
                    offset = msg.offset()
                    if offset is None or offset < pending[tp]:
                        continue
                    ts_type, ts_ms = msg.timestamp()
                    if ts_type != self._TS_NONE and ts_ms >= 0:
                        out[(tp[0], tp[1], pending[tp])] = ts_ms / 1000.0
                    del pending[tp]
                    # Stop this partition's fetching now that we have its record.
                    paused_tp = self._TP(tp[0], tp[1])
                    self._consumer.pause([paused_tp])
                    paused.append(paused_tp)
        finally:
            # librdkafka keeps a partition paused across unassign()/assign(), so a
            # later round for the same partition would never get a record. Resume first.
            if paused:
                self._consumer.resume(paused)
            self._consumer.unassign()

    def close(self) -> None:
        # Never subscribed, never committed: close() leaves no group state behind.
        self._consumer.close()
