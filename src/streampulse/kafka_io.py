"""Thin wrappers around confluent-kafka: topic setup and a batch consumer loop."""
from __future__ import annotations

import logging
import signal
import time
from collections.abc import Callable

from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from . import metrics
from .models import UsageEvent

log = logging.getLogger(__name__)


def ensure_topics(bootstrap: str, topics: list[str], partitions: int, retries: int = 30) -> None:
    """Create topics if missing. Retries because Kafka may still be starting."""
    for attempt in range(1, retries + 1):
        try:
            admin = AdminClient({"bootstrap.servers": bootstrap})
            existing = set(admin.list_topics(timeout=5).topics)
            new = [NewTopic(t, num_partitions=partitions, replication_factor=1)
                   for t in topics if t not in existing]
            for topic, fut in admin.create_topics(new).items() if new else []:
                try:
                    fut.result()
                    log.info("created topic %s (%d partitions)", topic, partitions)
                except KafkaException as e:
                    if "TOPIC_ALREADY_EXISTS" not in str(e):
                        raise
            return
        except KafkaException as e:
            log.warning("kafka not ready (attempt %d/%d): %s", attempt, retries, e)
            time.sleep(2)
    raise RuntimeError("could not reach Kafka to create topics")


def make_producer(bootstrap: str) -> Producer:
    return Producer({
        "bootstrap.servers": bootstrap,
        "acks": "all",                 # wait for all in-sync replicas
        "enable.idempotence": True,    # no duplicates from producer retries
        "linger.ms": 20,               # small wait lets librdkafka batch messages
        "compression.type": "lz4",
    })


def make_consumer(bootstrap: str, group: str, topic: str) -> Consumer:
    c = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": group,
        "auto.offset.reset": "earliest",
        # Commit manually, only AFTER Redis is updated -> at-least-once.
        "enable.auto.commit": False,
        "partition.assignment.strategy": "cooperative-sticky",
    })
    c.subscribe([topic])
    return c


def run_batch_consumer(
    consumer: Consumer,
    service: str,
    handle: Callable[[list[UsageEvent]], None],
    batch_size: int,
) -> None:
    """Poll in batches, hand valid events to `handle`, then commit offsets.

    If `handle` raises, offsets are not committed, so the batch is re-read
    after restart. Dedupe in the store makes that re-read harmless.
    """
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    try:
        while running:
            msgs = consumer.consume(num_messages=batch_size, timeout=1.0)
            if not msgs:
                continue
            events: list[UsageEvent] = []
            for m in msgs:
                if m.error():
                    log.error("kafka error: %s", m.error())
                    continue
                try:
                    events.append(UsageEvent.from_bytes(m.value()))
                except Exception:  # noqa: BLE001 - one bad message must not stop the stream
                    metrics.BAD_MESSAGES.labels(service).inc()
                    log.warning("dropping malformed message at offset %s", m.offset())
            metrics.EVENTS_CONSUMED.labels(service).inc(len(msgs))
            metrics.LAST_BATCH_SIZE.labels(service).set(len(msgs))
            with metrics.BATCH_SECONDS.labels(service).time():
                handle(events)
            consumer.commit(asynchronous=False)
    finally:
        consumer.close()  # leaves the group cleanly -> faster rebalance
        log.info("%s consumer closed", service)
