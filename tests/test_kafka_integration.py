"""Opt-in integration test against a real Redpanda broker.

Runs only when REDPANDA_TEST_BOOTSTRAP is set (e.g. ``localhost:9092``). If
REDPANDA_TEST_METRICS_URL is also set, both sources are compared on the same data.
Creates and deletes its own throwaway topic and group.
"""

from __future__ import annotations

import os
import time
import uuid

import pytest

BOOTSTRAP = os.environ.get("REDPANDA_TEST_BOOTSTRAP")
METRICS_URL = os.environ.get("REDPANDA_TEST_METRICS_URL")

pytestmark = pytest.mark.skipif(not BOOTSTRAP, reason="REDPANDA_TEST_BOOTSTRAP not set")
pytest.importorskip("confluent_kafka")

from confluent_kafka import Consumer, Producer, TopicPartition  # noqa: E402

# Documented import path; the package doesn't mark NewTopic as re-exported.
from confluent_kafka.admin import AdminClient, NewTopic  # type: ignore[attr-defined]  # noqa: E402

from timelag.sources.kafka_api import KafkaApiSource, build_client_config  # noqa: E402
from timelag.sources.public_metrics import PublicMetricsSource  # noqa: E402


def test_kafka_source_against_real_broker() -> None:
    assert BOOTSTRAP is not None
    suffix = uuid.uuid4().hex[:8]
    topic, group = f"timelag-it-{suffix}", f"timelag-it-group-{suffix}"
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    admin.create_topics([NewTopic(topic, num_partitions=2, replication_factor=1)])[topic].result(10)
    try:
        producer = Producer({"bootstrap.servers": BOOTSTRAP})
        for i in range(30):
            producer.produce(topic, value=b"x", partition=i % 2)  # 15 per partition
        assert producer.flush(10) == 0

        # Commit explicit offsets: p0 at 10 (5 behind), p1 fully caught up at 15.
        consumer = Consumer(
            {"bootstrap.servers": BOOTSTRAP, "group.id": group, "enable.auto.commit": False}
        )
        consumer.commit(
            offsets=[TopicPartition(topic, 0, 10), TopicPartition(topic, 1, 15)],
            asynchronous=False,
        )
        consumer.close()

        source = KafkaApiSource(
            build_client_config(BOOTSTRAP),
            topic_filter=lambda t: t == topic,
            group_filter=lambda g: g == group,
        )
        source.refresh()
        assert source.latest_offsets() == {(topic, 0): 15, (topic, 1): 15}
        assert source.committed_offsets() == {(group, topic, 0): 10, (group, topic, 1): 15}
        assert source.active_consumers() == {group: 0}

        if METRICS_URL:
            metrics = PublicMetricsSource([METRICS_URL])
            # Public metrics are refreshed by the broker periodically; poll briefly.
            deadline = time.monotonic() + 30
            while True:
                metrics.refresh()
                m_latest = {k: v for k, v in metrics.latest_offsets().items() if k[0] == topic}
                m_committed = {
                    k: v for k, v in metrics.committed_offsets().items() if k[0] == group
                }
                if m_latest == source.latest_offsets() and m_committed == (
                    source.committed_offsets()
                ):
                    break
                assert time.monotonic() < deadline, (m_latest, m_committed)
                time.sleep(1)
            metrics.close()
    finally:
        admin.delete_consumer_groups([group])[group].exception(10)
        admin.delete_topics([topic])[topic].result(10)


def test_exact_fetcher_against_real_broker() -> None:
    assert BOOTSTRAP is not None
    from timelag.exact import KafkaRecordFetcher, build_consumer_config, exporter_group_id

    suffix = uuid.uuid4().hex[:8]
    topic, customer_group = f"timelag-it-exact-{suffix}", f"timelag-it-customer-{suffix}"
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    admin.create_topics([NewTopic(topic, num_partitions=2, replication_factor=1)])[topic].result(10)
    exporter_group = exporter_group_id()
    try:
        base_ms = 1_700_000_000_000
        producer = Producer({"bootstrap.servers": BOOTSTRAP})
        for i in range(10):
            producer.produce(topic, value=b"x", partition=0, timestamp=base_ms + i * 1_000)
        for i in range(5):
            producer.produce(topic, value=b"y", partition=1, timestamp=base_ms + 60_000 + i)
        assert producer.flush(10) == 0

        # A "customer" group whose committed offsets must not be touched.
        consumer = Consumer(
            {
                "bootstrap.servers": BOOTSTRAP,
                "group.id": customer_group,
                "enable.auto.commit": False,
            }
        )
        consumer.commit(offsets=[TopicPartition(topic, 0, 3)], asynchronous=False)
        consumer.close()

        fetcher = KafkaRecordFetcher(
            build_consumer_config(build_client_config(BOOTSTRAP), exporter_group)
        )
        keys = [(topic, 0, 3), (topic, 0, 7), (topic, 0, 9), (topic, 1, 0)]
        try:
            fetcher.fetch_timestamps([(topic, 1, 4)], timeout=10)  # warm up the connection
            started = time.monotonic()
            out = fetcher.fetch_timestamps(keys, timeout=10)
            elapsed = time.monotonic() - started
        finally:
            fetcher.close()
        assert out == {
            (topic, 0, 3): (base_ms + 3_000) / 1000,
            (topic, 0, 7): (base_ms + 7_000) / 1000,
            (topic, 0, 9): (base_ms + 9_000) / 1000,
            (topic, 1, 0): (base_ms + 60_000) / 1000,
        }
        # Three rounds on partition 0. With librdkafka's default fetch.queue.backoff.ms
        # this took ~2 s (1 s per extra round); with the exporter's setting it's ~30 ms.
        assert elapsed < 1.0, f"fetch took {elapsed:.2f}s"

        # The exporter's consumer left no group behind and committed nothing...
        groups = {g.group_id for g in admin.list_consumer_groups().result(10).valid}
        assert exporter_group not in groups
        # ...and the customer's committed offset is unchanged.
        from confluent_kafka import ConsumerGroupTopicPartitions

        res = admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(customer_group)])[
            customer_group
        ].result(10)
        assert [(tp.partition, tp.offset) for tp in res.topic_partitions] == [(0, 3)]
    finally:
        admin.delete_consumer_groups([customer_group])[customer_group].exception(10)
        admin.delete_topics([topic])[topic].result(10)
