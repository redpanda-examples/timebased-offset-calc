"""Tests for the public_metrics source.

The fixture was captured from a real Redpanda v26.1.8 broker (single node,
`enable_consumer_group_metrics = [group, partition]`) and trimmed to throwaway
topics/groups plus a few unrelated metric families:

- timelag-fixture-orders: 3 partitions, high watermarks 40 / 50 / 60
- timelag-fixture-events: 1 partition, high watermark 25
- group timelag-fixture-lagging (inactive): read orders p0 fully (40), p1 to 20,
  never committed on p2 -> no series for p2
- group timelag-fixture-caughtup (inactive): events p0 at 25
- group timelag-fixture-active (1 consumer, other shard): events p0 at 25
"""

from __future__ import annotations

import base64
import logging
from pathlib import Path

import httpx
import pytest

from timelag.lag import Sample, compute_lag
from timelag.sources.base import OffsetSource, SourceError
from timelag.sources.public_metrics import (
    COMMITTED_OFFSET,
    ENABLE_METRICS_HINT,
    MISSING_COMMITTED_ERROR_AFTER,
    PublicMetricsSource,
    parse_public_metrics,
    redact_url,
)

FIXTURE = (Path(__file__).parent / "fixtures" / "public_metrics_sample.txt").read_text()
ORDERS = "timelag-fixture-orders"
EVENTS = "timelag-fixture-events"
URL = "http://redpanda-0:9644/public_metrics"


# --- parsing the real fixture -----------------------------------------------------


def test_fixture_latest_offsets() -> None:
    parsed = parse_public_metrics([FIXTURE])
    assert parsed.latest_offsets == {
        (ORDERS, 0): 40,
        (ORDERS, 1): 50,
        (ORDERS, 2): 60,
        (EVENTS, 0): 25,
    }


def test_fixture_excludes_internal_namespaces() -> None:
    topics = {t for t, _ in parse_public_metrics([FIXTURE]).latest_offsets}
    assert "controller" not in topics  # redpanda namespace
    assert "id_allocator" not in topics  # kafka_internal namespace


def test_fixture_committed_offsets() -> None:
    parsed = parse_public_metrics([FIXTURE])
    assert parsed.committed_offsets == {
        ("timelag-fixture-lagging", ORDERS, 0): 40,
        ("timelag-fixture-lagging", ORDERS, 1): 20,
        ("timelag-fixture-caughtup", EVENTS, 0): 25,
        ("timelag-fixture-active", EVENTS, 0): 25,
    }
    assert parsed.has_committed_family


def test_fixture_never_committed_partition_is_absent() -> None:
    parsed = parse_public_metrics([FIXTURE])
    assert ("timelag-fixture-lagging", ORDERS, 2) not in parsed.committed_offsets


def test_fixture_active_consumers() -> None:
    parsed = parse_public_metrics([FIXTURE])
    assert parsed.active_consumers == {
        "timelag-fixture-lagging": 0,
        "timelag-fixture-caughtup": 0,
        "timelag-fixture-active": 1,
    }
    assert parsed.has_consumers_family


def test_fixture_values_feed_compute_lag() -> None:
    # Same semantics end to end: high watermark vs next offset to read.
    parsed = parse_public_metrics([FIXTURE])
    latest = parsed.latest_offsets
    committed = parsed.committed_offsets
    hist0 = [Sample(0.0, latest[(ORDERS, 0)])]
    hist1 = [Sample(0.0, latest[(ORDERS, 1)])]
    caught_up = compute_lag(hist0, committed[("timelag-fixture-lagging", ORDERS, 0)], now=1.0)
    behind = compute_lag(hist1, committed[("timelag-fixture-lagging", ORDERS, 1)], now=1.0)
    assert caught_up.lag_seconds == 0.0
    assert not caught_up.ahead_of_log
    assert behind.offset_lag == 30


# --- deduplication ------------------------------------------------------------------

TWO_SHARDS = """\
# HELP redpanda_kafka_consumer_group_committed_offset Consumer group committed offset
# TYPE redpanda_kafka_consumer_group_committed_offset gauge
redpanda_kafka_consumer_group_committed_offset{redpanda_group="g",redpanda_partition="0",redpanda_topic="t",shard="1"} 7.000000
redpanda_kafka_consumer_group_committed_offset{redpanda_group="g",redpanda_partition="0",redpanda_topic="t",shard="4"} 9.000000
# HELP redpanda_kafka_consumer_group_consumers Number of consumers in a group
# TYPE redpanda_kafka_consumer_group_consumers gauge
redpanda_kafka_consumer_group_consumers{redpanda_group="g",shard="1"} 0.000000
redpanda_kafka_consumer_group_consumers{redpanda_group="g",shard="4"} 3.000000
"""


def test_dedupe_across_shards_takes_max() -> None:
    parsed = parse_public_metrics([TWO_SHARDS])
    assert parsed.committed_offsets == {("g", "t", 0): 9}
    assert parsed.active_consumers == {"g": 3}


def test_dedupe_across_brokers_takes_max() -> None:
    # Second broker reports a stale (lower) high watermark for one partition
    # and a partition the first broker doesn't report at all.
    other_broker = """\
# HELP redpanda_kafka_max_offset Latest readable offset of the partition (i.e. high watermark)
# TYPE redpanda_kafka_max_offset gauge
redpanda_kafka_max_offset{redpanda_namespace="kafka",redpanda_partition="0",redpanda_topic="timelag-fixture-orders"} 38.000000
redpanda_kafka_max_offset{redpanda_namespace="kafka",redpanda_partition="9",redpanda_topic="timelag-fixture-orders"} 5.000000
"""
    parsed = parse_public_metrics([FIXTURE, other_broker])
    assert parsed.latest_offsets[(ORDERS, 0)] == 40
    assert parsed.latest_offsets[(ORDERS, 9)] == 5
    # Order of brokers must not matter.
    assert parse_public_metrics([other_broker, FIXTURE]) == parsed


def test_malformed_partition_label_is_skipped() -> None:
    text = (
        "# TYPE redpanda_kafka_max_offset gauge\n"
        'redpanda_kafka_max_offset{redpanda_namespace="kafka",redpanda_partition="x",'
        'redpanda_topic="t"} 1\n'
        'redpanda_kafka_max_offset{redpanda_namespace="kafka",redpanda_partition="1",'
        'redpanda_topic="t"} 2\n'
    )
    assert parse_public_metrics([text]).latest_offsets == {("t", 1): 2}


def test_missing_families_are_flagged() -> None:
    only_max = "\n".join(ln for ln in FIXTURE.splitlines() if "consumer_group" not in ln)
    parsed = parse_public_metrics([only_max])
    assert not parsed.has_committed_family
    assert not parsed.has_consumers_family
    assert parsed.committed_offsets == {}
    assert parsed.latest_offsets  # still parsed


# --- the source (HTTP via a mock transport) -------------------------------------------


def make_source(
    handler: httpx.MockTransport | None = None, urls: list[str] | None = None, **kwargs: object
) -> PublicMetricsSource:
    transport = handler or httpx.MockTransport(lambda req: httpx.Response(200, text=FIXTURE))
    return PublicMetricsSource(urls or [URL], transport=transport, **kwargs)  # type: ignore[arg-type]


def test_source_satisfies_protocol() -> None:
    source: OffsetSource = make_source()
    assert source.name == "metrics"


def test_source_refresh_and_accessors() -> None:
    source = make_source()
    assert source.latest_offsets() == {}  # nothing before the first refresh
    source.refresh()
    assert source.latest_offsets()[(ORDERS, 2)] == 60
    assert source.committed_offsets()[("timelag-fixture-lagging", ORDERS, 1)] == 20
    assert source.active_consumers()["timelag-fixture-active"] == 1


def test_source_merges_all_urls() -> None:
    seen: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        seen.append(str(req.url))
        return httpx.Response(200, text=FIXTURE)

    urls = ["http://rp-0:9644/public_metrics", "http://rp-1:9644/public_metrics"]
    source = make_source(httpx.MockTransport(handler), urls=urls)
    source.refresh()
    assert seen == urls


def test_bearer_auth_header() -> None:
    headers: list[str | None] = []

    def handler(req: httpx.Request) -> httpx.Response:
        headers.append(req.headers.get("authorization"))
        return httpx.Response(200, text=FIXTURE)

    make_source(httpx.MockTransport(handler), bearer_token="tok123").refresh()
    assert headers == ["Bearer tok123"]


def test_basic_auth_header() -> None:
    headers: list[str | None] = []

    def handler(req: httpx.Request) -> httpx.Response:
        headers.append(req.headers.get("authorization"))
        return httpx.Response(200, text=FIXTURE)

    make_source(httpx.MockTransport(handler), basic_auth=("user", "pw")).refresh()
    assert headers == ["Basic " + base64.b64encode(b"user:pw").decode()]


def test_both_auth_types_rejected() -> None:
    with pytest.raises(ValueError):
        make_source(bearer_token="t", basic_auth=("u", "p"))


def test_no_urls_rejected() -> None:
    with pytest.raises(ValueError):
        PublicMetricsSource([])


# --- failures ---------------------------------------------------------------------


def test_http_error_status_raises_and_keeps_previous_snapshot() -> None:
    responses = iter([httpx.Response(200, text=FIXTURE), httpx.Response(503, text="down")])
    source = make_source(httpx.MockTransport(lambda req: next(responses)))
    source.refresh()
    before = source.latest_offsets()

    with pytest.raises(SourceError, match="HTTP 503"):
        source.refresh()
    assert source.latest_offsets() == before


def test_one_failing_broker_fails_whole_refresh() -> None:
    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.host == "rp-1":
            raise httpx.ConnectError("refused", request=req)
        return httpx.Response(200, text=FIXTURE)

    source = make_source(
        httpx.MockTransport(handler),
        urls=["http://rp-0:9644/public_metrics", "http://rp-1:9644/public_metrics"],
    )
    with pytest.raises(SourceError, match="rp-1"):
        source.refresh()
    assert source.latest_offsets() == {}


def test_error_message_never_contains_credentials() -> None:
    def handler(req: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError(f"cannot reach {req.url}", request=req)

    secret_url = "https://admin:hunter2@rp-0:9644/public_metrics?token=abc"
    source = make_source(httpx.MockTransport(handler), urls=[secret_url])
    with pytest.raises(SourceError) as info:
        source.refresh()
    msg = str(info.value)
    assert "hunter2" not in msg
    assert "abc" not in msg
    assert "rp-0:9644/public_metrics" in msg
    assert info.value.__cause__ is None  # httpx error (with full URL) not chained


def test_redact_url() -> None:
    assert redact_url("https://u:p@host:9644/public_metrics?x=1#f") == (
        "https://host:9644/public_metrics"
    )
    assert redact_url("http://host/public_metrics") == "http://host/public_metrics"


# --- missing-metric logging -----------------------------------------------------------


ONLY_MAX = "\n".join(ln for ln in FIXTURE.splitlines() if "consumer_group" not in ln)


def test_missing_committed_offset_warns_then_errors(caplog: pytest.LogCaptureFixture) -> None:
    # Missing on a new cluster (no group committed yet) or when disabled: ambiguous,
    # so a warning first, and an error with the rpk hint only once it persists.
    source = make_source(httpx.MockTransport(lambda req: httpx.Response(200, text=ONLY_MAX)))

    with caplog.at_level(logging.WARNING, logger="timelag.sources.public_metrics"):
        source.refresh()
        source.refresh()
    errors = [r for r in caplog.records if r.levelno == logging.ERROR]
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert errors == []
    committed_warning = next(w for w in warnings if COMMITTED_OFFSET in w)
    assert "no consumer group has committed offsets yet" in committed_warning
    assert ENABLE_METRICS_HINT in committed_warning
    assert len([w for w in warnings if "consumer_group_consumers" in w]) == 1

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="timelag.sources.public_metrics"):
        for _ in range(MISSING_COMMITTED_ERROR_AFTER + 5):
            source.refresh()
    errors = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1  # exactly once
    assert ENABLE_METRICS_HINT in errors[0].getMessage()
    assert "Serverless" in errors[0].getMessage()


def test_committed_offset_appearing_resets_and_logs(caplog: pytest.LogCaptureFixture) -> None:
    texts = iter([ONLY_MAX, FIXTURE, ONLY_MAX])
    source = make_source(httpx.MockTransport(lambda req: httpx.Response(200, text=next(texts))))
    with caplog.at_level(logging.INFO, logger="timelag.sources.public_metrics"):
        source.refresh()
        source.refresh()  # groups started committing
        source.refresh()  # missing again: warned again from the start
    msgs = [r.getMessage() for r in caplog.records if COMMITTED_OFFSET in r.getMessage()]
    assert sum("not exported yet" in m for m in msgs) == 2
    assert sum("is now exported" in m for m in msgs) == 1


def test_no_warning_when_families_present(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING, logger="timelag.sources.public_metrics"):
        make_source().refresh()
    assert caplog.records == []


def test_httpx_request_logging_never_leaks_credentials(caplog: pytest.LogCaptureFixture) -> None:
    # httpx logs full request URLs (userinfo + query) at INFO; the source must suppress that.
    secret_url = "https://admin:hunter2@rp-0:9644/public_metrics?token=abc"
    source = make_source(urls=[secret_url])
    with caplog.at_level(logging.DEBUG):
        source.refresh()
    assert "hunter2" not in caplog.text
    assert "token=abc" not in caplog.text
