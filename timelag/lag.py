"""Pure time-lag computation. No I/O.

Given a partition's rolling history of ``(ts, latest_offset)`` samples and a
consumer group's committed offset ``C`` (the next offset the group will read),
estimate when the message at offset ``C`` was written. That is the moment the
partition's latest offset (high watermark) first moved above ``C``, found by
linear interpolation between the two samples that bracket ``C``.
"""

from __future__ import annotations

from bisect import bisect_right
from collections.abc import Sequence
from dataclasses import dataclass
from typing import NamedTuple


class Sample(NamedTuple):
    """One observation of a partition's high watermark."""

    ts: float
    latest_offset: int


@dataclass(frozen=True, slots=True)
class LagResult:
    """Result of :func:`compute_lag`.

    ``lag_seconds`` is ``None`` when no value should be emitted for the series.
    ``truncated`` means the lag is older than the history window, so
    ``lag_seconds`` is a lower bound. ``ahead_of_log`` means the committed
    offset is past the high watermark (stuck consumer, e.g. topic recreated).
    """

    lag_seconds: float | None
    offset_lag: int
    truncated: bool = False
    ahead_of_log: bool = False


_NO_RESULT = LagResult(lag_seconds=None, offset_lag=0)


def _offset_key(sample: Sample) -> int:
    return sample.latest_offset


def compute_lag(history: Sequence[Sample], committed: int, now: float) -> LagResult:
    """Compute time-based lag for one (group, topic, partition).

    ``history`` must be sorted ascending by ``ts`` with non-decreasing
    ``latest_offset`` (the history layer resets it when offsets go backwards).
    ``latest_offset`` is the high watermark, so a caught-up group has
    ``committed == latest_offset``.
    """
    # Rule 1: no history.
    if not history:
        return _NO_RESULT
    # Rule 2: group has never committed on this partition.
    if committed < 0:
        return _NO_RESULT

    oldest = history[0]
    newest = history[-1]
    offset_lag = max(0, newest.latest_offset - committed)

    # Rule 3: committed ahead of the log.
    if committed > newest.latest_offset:
        return LagResult(lag_seconds=0.0, offset_lag=offset_lag, ahead_of_log=True)
    # Rule 4: caught up.
    if committed >= newest.latest_offset:
        return LagResult(lag_seconds=0.0, offset_lag=offset_lag)
    # Rule 5: older than the history window; value is a lower bound.
    if committed < oldest.latest_offset:
        return LagResult(
            lag_seconds=max(0.0, now - oldest.ts),
            offset_lag=offset_lag,
            truncated=True,
        )

    # Rule 6: interpolate. Here oldest.latest_offset <= committed < newest.latest_offset,
    # so 1 <= i <= len(history) - 1. bisect_right makes `a` the *latest* sample with
    # latest_offset <= committed, so idle plateaus don't overstate lag.
    i = bisect_right(history, committed, key=_offset_key)
    a = history[i - 1]
    b = history[i]
    fraction = (committed - a.latest_offset) / (b.latest_offset - a.latest_offset)
    t_star = a.ts + fraction * (b.ts - a.ts)
    return LagResult(lag_seconds=max(0.0, now - t_star), offset_lag=offset_lag)
