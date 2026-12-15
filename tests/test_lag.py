"""Tests for timelag.lag.compute_lag, covering every rule in CLAUDE.md section 3."""

from __future__ import annotations

from collections import deque
from itertools import pairwise

import pytest

from timelag.lag import LagResult, Sample, compute_lag

# 12:00:00 expressed as seconds; any base works, this keeps the arithmetic readable.
T0 = 12 * 3600.0

WORKED_HISTORY = [
    Sample(T0, 10_000),  # 12:00:00
    Sample(T0 + 30, 10_600),  # 12:00:30
    Sample(T0 + 60, 11_200),  # 12:01:00
    Sample(T0 + 90, 11_800),  # 12:01:30 (now)
]
NOW = T0 + 90


# --- Worked example ---------------------------------------------------------


def test_worked_example_is_exactly_75_seconds() -> None:
    result = compute_lag(WORKED_HISTORY, committed=10_300, now=NOW)
    assert result.lag_seconds == 75.0
    assert result.offset_lag == 1_500
    assert not result.truncated
    assert not result.ahead_of_log


def test_works_with_deque_history() -> None:
    result = compute_lag(deque(WORKED_HISTORY, maxlen=10), committed=10_300, now=NOW)
    assert result.lag_seconds == 75.0


# --- Rule 1: no history ------------------------------------------------------


def test_rule1_no_history() -> None:
    assert compute_lag([], committed=100, now=NOW) == LagResult(lag_seconds=None, offset_lag=0)


# --- Rule 2: no committed offset ----------------------------------------------


@pytest.mark.parametrize("committed", [-1, -1001])
def test_rule2_no_committed_offset(committed: int) -> None:
    result = compute_lag(WORKED_HISTORY, committed=committed, now=NOW)
    assert result == LagResult(lag_seconds=None, offset_lag=0)


def test_rule2_with_empty_history_matches_rule1() -> None:
    assert compute_lag([], committed=-1, now=NOW) == compute_lag([], committed=5, now=NOW)


# --- Rule 3: committed ahead of log ------------------------------------------


def test_rule3_committed_ahead_of_log() -> None:
    result = compute_lag(WORKED_HISTORY, committed=20_000, now=NOW)
    assert result.lag_seconds == 0.0
    assert result.ahead_of_log
    assert result.offset_lag == 0
    assert not result.truncated


def test_rule3_one_past_high_watermark() -> None:
    result = compute_lag(WORKED_HISTORY, committed=11_801, now=NOW)
    assert result.ahead_of_log


# --- Rule 4: caught up --------------------------------------------------------


def test_rule4_caught_up_at_high_watermark() -> None:
    # latest_offset is the high watermark (verified against Redpanda), so
    # committed == latest_offset means nothing is left to read.
    result = compute_lag(WORKED_HISTORY, committed=11_800, now=NOW)
    assert result == LagResult(lag_seconds=0.0, offset_lag=0)


def test_rule4_caught_up_on_empty_partition() -> None:
    result = compute_lag([Sample(T0, 0)], committed=0, now=NOW)
    assert result == LagResult(lag_seconds=0.0, offset_lag=0)


# --- Rule 5: older than the history window ------------------------------------


def test_rule5_truncated_lower_bound() -> None:
    result = compute_lag(WORKED_HISTORY, committed=9_000, now=NOW)
    assert result.lag_seconds == 90.0  # now - oldest.ts
    assert result.truncated
    assert result.offset_lag == 2_800
    assert not result.ahead_of_log


def test_rule5_single_sample() -> None:
    result = compute_lag([Sample(T0, 500)], committed=100, now=T0 + 15)
    assert result.lag_seconds == 15.0
    assert result.truncated
    assert result.offset_lag == 400


def test_rule5_clamps_negative() -> None:
    # Clock oddity: now earlier than the oldest sample must not yield negative lag.
    result = compute_lag(WORKED_HISTORY, committed=9_000, now=T0 - 10)
    assert result.lag_seconds == 0.0
    assert result.truncated


# --- Rule 6: interpolation ------------------------------------------------------


def test_rule6_committed_equals_oldest_offset() -> None:
    # Message 10,000 was written once the HWM moved past 10,000: right at 12:00:00
    # in the interpolation model (start of the 12:00:00-12:00:30 bracket).
    result = compute_lag(WORKED_HISTORY, committed=10_000, now=NOW)
    assert result.lag_seconds == 90.0
    assert not result.truncated


def test_rule6_committed_on_sample_boundary() -> None:
    result = compute_lag(WORKED_HISTORY, committed=10_600, now=NOW)
    assert result.lag_seconds == 60.0  # bracket is 12:00:30-12:01:00, t* = 12:00:30


def test_rule6_last_bracket() -> None:
    result = compute_lag(WORKED_HISTORY, committed=11_500, now=NOW)
    # t* = 12:01:00 + 300/600 * 30 = 12:01:15
    assert result.lag_seconds == 15.0
    assert result.offset_lag == 300


def test_rule6_idle_plateau_uses_latest_sample() -> None:
    # Partition idle at 1,000 from T0 to T0+60 (repeated samples), then moves.
    history = [
        Sample(T0, 1_000),
        Sample(T0 + 15, 1_000),
        Sample(T0 + 30, 1_000),
        Sample(T0 + 45, 1_000),
        Sample(T0 + 60, 1_000),
        Sample(T0 + 75, 1_100),
    ]
    result = compute_lag(history, committed=1_000, now=T0 + 90)
    # Bracket must be (T0+60, T0+75), so t* = T0+60 and lag = 30, not 90.
    assert result.lag_seconds == 30.0
    assert result.offset_lag == 100


def test_rule6_clamps_negative() -> None:
    result = compute_lag(WORKED_HISTORY, committed=11_500, now=T0)
    assert result.lag_seconds == 0.0


def test_rule6_lag_non_increasing_as_committed_advances() -> None:
    lags = []
    for committed in range(9_000, 11_801, 50):
        lag = compute_lag(WORKED_HISTORY, committed=committed, now=NOW).lag_seconds
        assert lag is not None
        lags.append(lag)
    assert all(x >= y for x, y in pairwise(lags))


# --- offset_lag ------------------------------------------------------------------


@pytest.mark.parametrize(
    ("committed", "expected"),
    [(9_000, 2_800), (10_300, 1_500), (11_800, 0), (12_000, 0)],
)
def test_offset_lag(committed: int, expected: int) -> None:
    assert compute_lag(WORKED_HISTORY, committed=committed, now=NOW).offset_lag == expected
