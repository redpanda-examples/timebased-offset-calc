"""Demo load for the time-lag exporter: a steady producer and a consumer that pauses.

The consumer repeats a cycle: consume normally for --run seconds, then pause for
--pause seconds while staying in the group (it keeps polling, so it doesn't leave and
the exporter keeps treating the group as active), then catch up. During the pause
``redpanda_consumer_group_lag_seconds`` rises by about one second per second; after
it resumes, the lag drops back to about 0.

This is a demo client with its own consumer group. It is not part of the exporter.
"""

from __future__ import annotations

import argparse
import threading
import time

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic


def log(msg: str) -> None:
    print(f"{time.strftime('%H:%M:%S')} {msg}", flush=True)


def ensure_topic(bootstrap: str, topic: str, partitions: int) -> None:
    admin = AdminClient({"bootstrap.servers": bootstrap})
    if topic in admin.list_topics(timeout=10).topics:
        return
    fut = admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])
    fut[topic].result(30)
    log(f"created topic {topic} ({partitions} partitions)")


def produce_forever(bootstrap: str, topic: str, rate: float, stop: threading.Event) -> None:
    producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 50})
    interval = 1.0 / rate
    next_at = time.monotonic()
    n = 0
    while not stop.is_set():
        producer.produce(topic, value=f"order-{n}".encode())
        producer.poll(0)
        n += 1
        next_at += interval
        stop.wait(max(0.0, next_at - time.monotonic()))
    producer.flush(10)


def consume_with_pauses(
    bootstrap: str, topic: str, group: str, run_s: float, pause_s: float
) -> None:
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
            "auto.commit.interval.ms": 1000,
        }
    )
    consumer.subscribe([topic])
    phase, phase_end = "consuming", time.monotonic() + run_s
    log(f"consumer: {phase} for {run_s:.0f}s")
    while True:
        now = time.monotonic()
        if now >= phase_end:
            if phase == "consuming":
                phase, phase_end = "paused", now + pause_s
            else:
                phase, phase_end = "consuming", now + run_s
                consumer.resume(consumer.assignment())
            log(f"consumer: {phase} for {phase_end - now:.0f}s")
        if phase == "paused":
            # Pausing the current assignment (idempotent) keeps group membership:
            # poll() still runs, so heartbeats and max.poll.interval.ms are satisfied.
            consumer.pause(consumer.assignment())
        consumer.poll(0.5)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="orders")
    p.add_argument("--group", default="orders-service")
    p.add_argument("--partitions", type=int, default=3)
    p.add_argument("--rate", type=float, default=20.0, help="messages per second")
    p.add_argument("--run", type=float, default=40.0, help="seconds consuming per cycle")
    p.add_argument("--pause", type=float, default=90.0, help="seconds paused per cycle")
    args = p.parse_args()

    ensure_topic(args.bootstrap, args.topic, args.partitions)
    stop = threading.Event()
    threading.Thread(
        target=produce_forever, args=(args.bootstrap, args.topic, args.rate, stop), daemon=True
    ).start()
    log(f"producer: {args.rate:g} msg/s to {args.topic}")
    consume_with_pauses(args.bootstrap, args.topic, args.group, args.run, args.pause)


if __name__ == "__main__":
    main()
