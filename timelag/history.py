"""Per-partition rolling history of high-watermark samples.

No clock reads and no metrics here: the collector passes the cycle timestamp in
and turns the returned resets into ``timelag_history_resets_total``.
"""

from __future__ import annotations

import logging
import math
from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field

from timelag.lag import Sample

logger = logging.getLogger(__name__)

PartitionKey = tuple[str, int]  # (topic, partition)


@dataclass(frozen=True, slots=True)
class UpdateResult:
    """What changed during one :meth:`HistoryStore.update` call."""

    resets: list[PartitionKey] = field(default_factory=list)
    """Partitions whose offset went backwards; their history was cleared."""
    evicted: list[PartitionKey] = field(default_factory=list)
    """Partitions dropped because they were not seen for 2 x history window."""
    clock_reset: bool = False
    """The cycle timestamp was earlier than the previous one; all history was cleared."""


@dataclass(slots=True)
class _Partition:
    samples: deque[Sample]
    last_seen: float


_EMPTY: tuple[Sample, ...] = ()


class HistoryStore:
    """Rolling ``(ts, latest_offset)`` history for every ``(topic, partition)``."""

    def __init__(self, history_window_seconds: float, sample_interval_seconds: float) -> None:
        if sample_interval_seconds <= 0:
            raise ValueError("sample_interval_seconds must be > 0")
        if history_window_seconds < sample_interval_seconds:
            raise ValueError("history_window_seconds must be >= sample_interval_seconds")
        self._window = float(history_window_seconds)
        self._interval = float(sample_interval_seconds)
        self._maxlen = math.ceil(history_window_seconds / sample_interval_seconds)
        # An idle partition gets a fresh sample once per interval. Half an interval
        # of tolerance absorbs scrape-completion jitter (a cycle landing at 14.9 s
        # instead of 15 s) while still dropping duplicate updates within one cycle.
        self._min_idle_gap = self._interval / 2
        self._partitions: dict[PartitionKey, _Partition] = {}
        self._last_ts: float | None = None

    @property
    def maxlen(self) -> int:
        """Samples kept per partition."""
        return self._maxlen

    def estimated_max_samples(self, partition_count: int) -> int:
        """Upper bound on samples held for ``partition_count`` partitions."""
        return partition_count * self._maxlen

    def __len__(self) -> int:
        return len(self._partitions)

    def __contains__(self, key: object) -> bool:
        return key in self._partitions

    def partitions(self) -> list[PartitionKey]:
        return list(self._partitions)

    def total_samples(self) -> int:
        return sum(len(p.samples) for p in self._partitions.values())

    def get(self, topic: str, partition: int) -> Sequence[Sample]:
        """History for one partition, oldest first. Empty if unknown. Do not mutate."""
        entry = self._partitions.get((topic, partition))
        return entry.samples if entry is not None else _EMPTY

    def update(self, latest_offsets: Mapping[PartitionKey, int], ts: float) -> UpdateResult:
        """Record one cycle's latest offsets, all stamped with ``ts``.

        ``ts`` is the time the cycle's scrape completed (one timestamp for all
        partitions).
        """
        resets: list[PartitionKey] = []
        clock_reset = False

        if self._last_ts is not None and ts < self._last_ts:
            # Wall clock stepped backwards. compute_lag needs ts-sorted history,
            # and every stored timestamp is now in the "future": start over.
            logger.warning(
                "sample timestamp went backwards by %.3fs; clearing all history",
                self._last_ts - ts,
            )
            self._partitions.clear()
            clock_reset = True
        self._last_ts = ts

        for key, offset in latest_offsets.items():
            entry = self._partitions.get(key)
            if entry is None:
                entry = _Partition(samples=deque(maxlen=self._maxlen), last_seen=ts)
                self._partitions[key] = entry
            entry.last_seen = ts
            samples = entry.samples

            if samples:
                last = samples[-1]
                if offset < last.latest_offset:
                    logger.warning(
                        "offset went backwards for topic=%s partition=%d (%d -> %d); "
                        "clearing partition history",
                        key[0],
                        key[1],
                        last.latest_offset,
                        offset,
                    )
                    samples.clear()
                    resets.append(key)
                elif offset == last.latest_offset and ts - last.ts < self._min_idle_gap:
                    continue

            samples.append(Sample(ts, offset))

        evicted = self._evict(ts)
        return UpdateResult(resets=resets, evicted=evicted, clock_reset=clock_reset)

    def _evict(self, ts: float) -> list[PartitionKey]:
        cutoff = ts - 2 * self._window
        evicted = [k for k, p in self._partitions.items() if p.last_seen < cutoff]
        for key in evicted:
            del self._partitions[key]
        return evicted
