"""Unit tests for the kafka source, using a fake AdminClient (no broker needed)."""

from __future__ import annotations

import concurrent.futures
from collections.abc import Callable
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

import pytest

pytest.importorskip("confluent_kafka")

from confluent_kafka import (
    ConsumerGroupTopicPartitions,
    KafkaError,
    KafkaException,
    TopicPartition,
)

from timelag.sources.base import OffsetSource, SourceError
from timelag.sources.kafka_api import (
    KafkaApiSource,
    build_client_config,
    librdkafka_logger,
)

OFFSET_INVALID = -1001


class RecordingFuture(concurrent.futures.Future[Any]):
    """A Future that records when its result is read."""

    def __init__(self, events: list[str], label: str) -> None:
        super().__init__()
        self._events = events
        self._label = label

    def result(self, timeout: float | None = None) -> Any:
        self._events.append(f"read:{self._label}")
        return super().result(timeout)


def kafka_exc(code: int) -> KafkaException:
    return KafkaException(KafkaError(code))


@dataclass
class FakeAdmin:
    groups: list[str] = field(default_factory=list)
    list_errors: list[Any] = field(default_factory=list)
    # group -> list of (topic, partition, offset) or an exception
    committed: dict[str, list[tuple[str, int, int]] | BaseException] = field(default_factory=dict)
    members: dict[str, int | BaseException] = field(default_factory=dict)
    # topic -> {partition: latest offset or exception}
    latest: dict[str, dict[int, int | BaseException]] = field(default_factory=dict)
    events: list[str] = field(default_factory=list)
    requested_groups: list[str] = field(default_factory=list)
    requested_offsets: list[tuple[str, int]] = field(default_factory=list)
    hang: str | None = None  # name of a call whose future never completes
    polls: int = 0

    def poll(self, timeout: float) -> int:
        self.polls += 1
        return 0

    def _future(self, label: str, value: Any = None, exc: BaseException | None = None) -> Any:
        f = RecordingFuture(self.events, label)
        if self.hang == label.split(":")[0]:
            return f
        if exc is not None:
            f.set_exception(exc)
        else:
            f.set_result(value)
        return f

    def list_consumer_groups(self, **_: Any) -> Any:
        self.events.append("call:list_consumer_groups")
        listing = SimpleNamespace(
            valid=[SimpleNamespace(group_id=g) for g in self.groups], errors=self.list_errors
        )
        return self._future("groups", listing)

    def list_consumer_group_offsets(
        self, request: list[ConsumerGroupTopicPartitions], **_: Any
    ) -> dict[str, Any]:
        assert len(request) == 1, "real client accepts one group per request"
        group = request[0].group_id
        self.events.append(f"call:list_consumer_group_offsets:{group}")
        self.requested_groups.append(group)
        data = self.committed.get(group, [])
        if isinstance(data, BaseException):
            return {group: self._future(f"committed:{group}", exc=data)}
        tps = [TopicPartition(t, p, o) for t, p, o in data]
        return {group: self._future(f"committed:{group}", ConsumerGroupTopicPartitions(group, tps))}

    def describe_consumer_groups(self, groups: list[str], **_: Any) -> dict[str, Any]:
        assert groups, "real client rejects an empty list"
        self.events.append("call:describe_consumer_groups")
        out = {}
        for g in groups:
            m = self.members.get(g, 0)
            if isinstance(m, BaseException):
                out[g] = self._future(f"describe:{g}", exc=m)
            else:
                out[g] = self._future(f"describe:{g}", SimpleNamespace(members=[object()] * m))
        return out

    def list_topics(self, **_: Any) -> Any:
        self.events.append("call:list_topics")
        topics = {
            t: SimpleNamespace(error=None, partitions={p: object() for p in parts})
            for t, parts in self.latest.items()
        }
        return SimpleNamespace(topics=topics)

    def list_offsets(self, request: dict[TopicPartition, Any], **_: Any) -> dict[Any, Any]:
        assert request, "real client rejects an empty request"
        self.events.append("call:list_offsets")
        out = {}
        for tp in request:
            self.requested_offsets.append((tp.topic, tp.partition))
            value = self.latest[tp.topic][tp.partition]
            if isinstance(value, BaseException):
                out[tp] = self._future("latest", exc=value)
            else:
                out[tp] = self._future("latest", SimpleNamespace(offset=value))
        return out


def make_source(
    admin: FakeAdmin,
    group_filter: Callable[[str], bool] | None = None,
    topic_filter: Callable[[str], bool] | None = None,
    timeout: float = 1.0,
) -> KafkaApiSource:
    kwargs: dict[str, Any] = {}
    if group_filter is not None:
        kwargs["group_filter"] = group_filter
    if topic_filter is not None:
        kwargs["topic_filter"] = topic_filter
    return KafkaApiSource({}, admin=admin, timeout_seconds=timeout, **kwargs)


def standard_admin() -> FakeAdmin:
    return FakeAdmin(
        groups=["lagging", "caughtup", "active"],
        committed={
            "lagging": [("orders", 0, 40), ("orders", 1, 20), ("orders", 2, OFFSET_INVALID)],
            "caughtup": [("events", 0, 25)],
            "active": [("events", 0, 25)],
        },
        members={"lagging": 0, "caughtup": 0, "active": 1},
        latest={"orders": {0: 40, 1: 50, 2: 60}, "events": {0: 25}},
    )


# --- snapshot -------------------------------------------------------------------


def test_satisfies_protocol() -> None:
    source: OffsetSource = make_source(FakeAdmin())
    assert source.name == "kafka"


def test_refresh_builds_snapshot() -> None:
    source = make_source(standard_admin())
    assert source.latest_offsets() == {}
    source.refresh()
    assert source.latest_offsets() == {
        ("orders", 0): 40,
        ("orders", 1): 50,
        ("orders", 2): 60,
        ("events", 0): 25,
    }
    assert source.committed_offsets() == {
        ("lagging", "orders", 0): 40,
        ("lagging", "orders", 1): 20,
        ("caughtup", "events", 0): 25,
        ("active", "events", 0): 25,
    }
    assert source.active_consumers() == {"lagging": 0, "caughtup": 0, "active": 1}


def test_never_committed_partition_is_absent() -> None:
    source = make_source(standard_admin())
    source.refresh()
    assert ("lagging", "orders", 2) not in source.committed_offsets()


def test_one_offsets_request_per_group() -> None:
    admin = standard_admin()
    make_source(admin).refresh()
    assert sorted(admin.requested_groups) == ["active", "caughtup", "lagging"]


def test_committed_offsets_read_before_latest_offsets_requested() -> None:
    admin = standard_admin()
    make_source(admin).refresh()
    reads = [i for i, e in enumerate(admin.events) if e.startswith("read:committed:")]
    list_offsets_call = admin.events.index("call:list_offsets")
    assert reads
    assert max(reads) < list_offsets_call


def test_empty_cluster() -> None:
    admin = FakeAdmin()
    source = make_source(admin)
    source.refresh()
    assert source.latest_offsets() == {}
    assert source.committed_offsets() == {}
    assert "call:list_offsets" not in admin.events
    assert "call:describe_consumer_groups" not in admin.events


# --- filters --------------------------------------------------------------------


def test_group_filter_skips_requests_for_excluded_groups() -> None:
    admin = standard_admin()
    admin.groups.append("timelag-exporter-123")
    source = make_source(admin, group_filter=lambda g: not g.startswith("timelag-exporter-"))
    source.refresh()
    assert "timelag-exporter-123" not in admin.requested_groups
    assert "timelag-exporter-123" not in source.active_consumers()


def test_topic_filter_applies_to_latest_and_committed() -> None:
    admin = standard_admin()
    source = make_source(admin, topic_filter=lambda t: t == "orders")
    source.refresh()
    assert {t for t, _ in admin.requested_offsets} == {"orders"}
    assert {t for _, t, _ in source.committed_offsets()} == {"orders"}


# --- races & errors ---------------------------------------------------------------


def test_group_deleted_during_refresh_is_skipped() -> None:
    admin = standard_admin()
    admin.committed["caughtup"] = kafka_exc(KafkaError.GROUP_ID_NOT_FOUND)
    source = make_source(admin)
    source.refresh()
    assert not any(g == "caughtup" for g, _, _ in source.committed_offsets())
    assert ("lagging", "orders", 0) in source.committed_offsets()


def test_topic_deleted_during_refresh_is_skipped() -> None:
    admin = standard_admin()
    admin.latest["events"][0] = kafka_exc(KafkaError.UNKNOWN_TOPIC_OR_PART)
    source = make_source(admin)
    source.refresh()
    assert ("events", 0) not in source.latest_offsets()
    assert ("orders", 0) in source.latest_offsets()


def test_committed_fetch_error_fails_refresh_and_keeps_snapshot() -> None:
    admin = standard_admin()
    source = make_source(admin)
    source.refresh()
    before = (source.latest_offsets(), source.committed_offsets())

    admin.committed["lagging"] = kafka_exc(KafkaError.GROUP_AUTHORIZATION_FAILED)
    with pytest.raises(SourceError, match="GROUP_AUTHORIZATION_FAILED"):
        source.refresh()
    assert (source.latest_offsets(), source.committed_offsets()) == before


def test_latest_fetch_error_fails_refresh() -> None:
    admin = standard_admin()
    admin.latest["orders"][1] = kafka_exc(KafkaError.TOPIC_AUTHORIZATION_FAILED)
    with pytest.raises(SourceError, match="TOPIC_AUTHORIZATION_FAILED"):
        make_source(admin).refresh()


def test_partial_group_listing_fails_refresh() -> None:
    admin = standard_admin()
    # The real client reports these as bare KafkaError objects, not exceptions.
    admin.list_errors = [KafkaError(KafkaError._TIMED_OUT)]
    with pytest.raises(SourceError, match=r"failed on 1 broker.*_TIMED_OUT"):
        make_source(admin).refresh()


def test_timeout_fails_refresh() -> None:
    admin = standard_admin()
    admin.hang = "committed"
    with pytest.raises(SourceError, match="timed out"):
        make_source(admin, timeout=0.01).refresh()


def test_failed_describe_leaves_count_unknown() -> None:
    admin = standard_admin()
    admin.members["active"] = kafka_exc(KafkaError.GROUP_AUTHORIZATION_FAILED)
    source = make_source(admin)
    source.refresh()
    assert "active" not in source.active_consumers()
    assert source.active_consumers()["lagging"] == 0


# --- client config ----------------------------------------------------------------


def test_plaintext_config() -> None:
    conf = build_client_config("rp-0:9092,rp-1:9092", timeout_seconds=5)
    assert conf["bootstrap.servers"] == "rp-0:9092,rp-1:9092"
    assert conf["security.protocol"] == "PLAINTEXT"
    assert conf["socket.timeout.ms"] == 5000
    assert conf["logger"] is librdkafka_logger
    assert not any(k.startswith(("sasl.", "ssl.")) for k in conf)


def test_sasl_ssl_config() -> None:
    conf = build_client_config(
        "rp:9092",
        security_protocol="SASL_SSL",
        sasl_mechanism="SCRAM-SHA-512",
        username="u",
        password="p",
        ca_file="/etc/ca.pem",
    )
    assert conf["sasl.mechanism"] == "SCRAM-SHA-512"
    assert conf["sasl.username"] == "u"
    assert conf["sasl.password"] == "p"
    assert conf["ssl.ca.location"] == "/etc/ca.pem"
    assert "enable.ssl.certificate.verification" not in conf


def test_insecure_tls_config() -> None:
    conf = build_client_config("rp:9092", security_protocol="SSL", insecure_skip_verify=True)
    assert conf["enable.ssl.certificate.verification"] is False
    assert conf["ssl.endpoint.identification.algorithm"] == "none"


def test_tls_options_ignored_for_plaintext() -> None:
    conf = build_client_config("rp:9092", ca_file="/etc/ca.pem", insecure_skip_verify=True)
    assert not any(k.startswith(("ssl.", "enable.ssl")) for k in conf)


def test_sasl_without_credentials_rejected() -> None:
    with pytest.raises(ValueError, match="username and password"):
        build_client_config("rp:9092", security_protocol="SASL_SSL", sasl_mechanism="SCRAM-SHA-256")


def test_real_admin_client_accepts_config() -> None:
    # Building a real client validates every key with librdkafka (no connection is made
    # until a request is sent).
    conf = build_client_config(
        "127.0.0.1:1",
        security_protocol="SASL_SSL",
        sasl_mechanism="SCRAM-SHA-256",
        username="u",
        password="p",
        insecure_skip_verify=True,
    )
    KafkaApiSource(conf)


def test_admin_polled_after_every_refresh_so_librdkafka_logs_are_delivered() -> None:
    admin = standard_admin()
    source = make_source(admin)
    source.refresh()
    assert admin.polls == 1
    admin.committed["lagging"] = kafka_exc(KafkaError.GROUP_AUTHORIZATION_FAILED)
    with pytest.raises(SourceError):
        source.refresh()
    assert admin.polls == 2  # also on failure, when the logs matter most
