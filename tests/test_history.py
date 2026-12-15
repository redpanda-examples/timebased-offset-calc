"""Tests for timelag.history.HistoryStore (CLAUDE.md section 3, history maintenance)."""

from __future__ import annotations

import logging

import pytest

from timelag.history import HistoryStore
from timelag.lag import Sample, compute_lag

INTERVAL = 15.0
WINDOW = 60.0  # small window -> maxlen 4, easy to reason about
T0 = 1_000_000.0
TP = ("orders", 0)


def make_store(window: float = WINDOW, interval: float = INTERVAL) -> HistoryStore:
    return HistoryStore(history_window_seconds=window, sample_interval_seconds=interval)


# --- construction -------------------------------------------------------------


def test_maxlen_is_ceil_of_window_over_interval() -> None:
    assert make_store(60, 15).maxlen == 4
    assert make_store(21_600, 15).maxlen == 1_440
    assert make_store(100, 15).maxlen == 7  # 6.67 -> 7


@pytest.mark.parametrize(("window", "interval"), [(60, 0), (60, -1), (10, 15)])
def test_invalid_config_rejected(window: float, interval: float) -> None:
    with pytest.raises(ValueError):
        make_store(window, interval)


def test_estimated_max_samples() -> None:
    assert make_store(60, 15).estimated_max_samples(1_000) == 4_000


# --- appending & maxlen ---------------------------------------------------------


def test_appends_one_sample_per_cycle() -> None:
    store = make_store()
    for i in range(3):
        store.update({TP: 100 * i}, ts=T0 + i * INTERVAL)
    assert list(store.get(*TP)) == [
        Sample(T0, 0),
        Sample(T0 + 15, 100),
        Sample(T0 + 30, 200),
    ]


def test_maxlen_drops_oldest() -> None:
    store = make_store()
    for i in range(10):
        store.update({TP: 100 * i}, ts=T0 + i * INTERVAL)
    history = store.get(*TP)
    assert len(history) == 4
    assert history[0] == Sample(T0 + 6 * INTERVAL, 600)
    assert history[-1] == Sample(T0 + 9 * INTERVAL, 900)


def test_unknown_partition_returns_empty() -> None:
    assert len(make_store().get("nope", 0)) == 0


def test_partitions_are_independent() -> None:
    store = make_store()
    store.update({("a", 0): 10, ("a", 1): 20, ("b", 0): 30}, ts=T0)
    assert len(store) == 3
    assert list(store.get("a", 1)) == [Sample(T0, 20)]
    assert store.total_samples() == 3


# --- idle partitions & duplicates -------------------------------------------------


def test_idle_partition_still_gets_one_sample_per_interval() -> None:
    store = make_store()
    for i in range(3):
        store.update({TP: 500}, ts=T0 + i * INTERVAL)
    assert [s.ts for s in store.get(*TP)] == [T0, T0 + 15, T0 + 30]


def test_idle_partition_tolerates_scrape_jitter() -> None:
    store = make_store()
    store.update({TP: 500}, ts=T0)
    store.update({TP: 500}, ts=T0 + 14.8)  # cycle completed slightly early
    assert len(store.get(*TP)) == 2


def test_duplicate_update_within_cycle_is_ignored() -> None:
    store = make_store()
    store.update({TP: 500}, ts=T0)
    store.update({TP: 500}, ts=T0 + 0.5)
    assert list(store.get(*TP)) == [Sample(T0, 500)]


def test_changed_offset_always_appends() -> None:
    store = make_store()
    store.update({TP: 500}, ts=T0)
    store.update({TP: 501}, ts=T0 + 0.5)
    assert len(store.get(*TP)) == 2


# --- offset went backwards ----------------------------------------------------


def test_offset_decrease_resets_partition(caplog: pytest.LogCaptureFixture) -> None:
    store = make_store()
    store.update({TP: 1_000, ("other", 0): 50}, ts=T0)
    store.update({TP: 2_000, ("other", 0): 60}, ts=T0 + 15)

    with caplog.at_level(logging.WARNING, logger="timelag.history"):
        result = store.update({TP: 5, ("other", 0): 70}, ts=T0 + 30)

    assert result.resets == [TP]
    assert list(store.get(*TP)) == [Sample(T0 + 30, 5)]
    assert len(store.get("other", 0)) == 3  # untouched
    assert "offset went backwards" in caplog.text
    assert "orders" in caplog.text


def test_no_reset_reported_for_normal_cycle() -> None:
    store = make_store()
    store.update({TP: 1}, ts=T0)
    result = store.update({TP: 2}, ts=T0 + 15)
    assert result.resets == []
    assert result.evicted == []
    assert not result.clock_reset


def test_recreated_topic_gives_sane_lag() -> None:
    """Acceptance criterion 3: no negative or huge lag after a topic is recreated."""
    store = make_store()
    for i in range(4):
        store.update({TP: 10_000 + 1_000 * i}, ts=T0 + i * INTERVAL)

    # Topic recreated: offsets restart near zero.
    now = T0 + 4 * INTERVAL
    store.update({TP: 20}, ts=now)
    history = store.get(*TP)

    # Group still holding its old committed offset -> stuck-consumer signal, lag 0.
    stale = compute_lag(history, committed=12_500, now=now)
    assert stale.ahead_of_log
    assert stale.lag_seconds == 0.0

    # Group that restarted from 0 on the new topic -> bounded by time since reset.
    fresh = compute_lag(history, committed=0, now=now + INTERVAL)
    assert fresh.truncated
    assert fresh.lag_seconds is not None
    assert 0.0 <= fresh.lag_seconds <= INTERVAL


# --- wall clock went backwards ----------------------------------------------------


def test_clock_going_backwards_clears_everything(caplog: pytest.LogCaptureFixture) -> None:
    store = make_store()
    store.update({TP: 100, ("other", 0): 5}, ts=T0)
    store.update({TP: 200, ("other", 0): 6}, ts=T0 + 15)

    with caplog.at_level(logging.WARNING, logger="timelag.history"):
        result = store.update({TP: 300}, ts=T0 - 100)

    assert result.clock_reset
    assert result.resets == []  # not an offset reset
    assert list(store.get(*TP)) == [Sample(T0 - 100, 300)]
    assert ("other", 0) not in store
    assert "timestamp went backwards" in caplog.text


# --- eviction ---------------------------------------------------------------------


def test_partition_evicted_after_two_windows_unseen() -> None:
    store = make_store()
    store.update({TP: 1, ("gone", 0): 1}, ts=T0)

    # Just under 2 x window: still kept.
    result = store.update({TP: 2}, ts=T0 + 2 * WINDOW)
    assert result.evicted == []
    assert ("gone", 0) in store

    # Past 2 x window: dropped.
    result = store.update({TP: 3}, ts=T0 + 2 * WINDOW + 1)
    assert result.evicted == [("gone", 0)]
    assert ("gone", 0) not in store
    assert TP in store


def test_reappearing_partition_is_not_evicted() -> None:
    store = make_store()
    store.update({TP: 1}, ts=T0)
    store.update({}, ts=T0 + WINDOW)
    store.update({TP: 1}, ts=T0 + 1.5 * WINDOW)  # seen again
    result = store.update({}, ts=T0 + 3 * WINDOW)
    assert result.evicted == []
    assert TP in store


def test_evicted_partition_starts_fresh_when_it_returns() -> None:
    store = make_store()
    store.update({TP: 1_000}, ts=T0)
    store.update({}, ts=T0 + 3 * WINDOW)
    assert TP not in store
    store.update({TP: 1_000}, ts=T0 + 3 * WINDOW + 1)
    assert list(store.get(*TP)) == [Sample(T0 + 3 * WINDOW + 1, 1_000)]
