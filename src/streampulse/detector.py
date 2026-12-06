"""Anomaly-detector service: flags sudden spikes in a subscriber's usage.

Runs in its own consumer group, so it reads every event independently of the
aggregator. Because events are keyed by subscriber_id, all events for one
subscriber land on one partition and so on one detector instance: its EWMA
state is never updated by two pods at once, so no locks are needed.
"""
from __future__ import annotations

import logging

from confluent_kafka import Producer
from prometheus_client import start_http_server

from . import metrics
from .anomaly import evaluate
from .config import Settings, get_settings
from .kafka_io import make_consumer, make_producer, run_batch_consumer
from .models import Anomaly, UsageEvent
from .store import Store

SERVICE = "detector"
log = logging.getLogger(SERVICE)


def process_batch(store: Store, events: list[UsageEvent], settings: Settings) -> list[Anomaly]:
    fresh = store.filter_unseen(SERVICE, events, settings.dedupe_ttl_sec)
    metrics.DUPLICATES.labels(SERVICE).inc(len(events) - len(fresh))
    if not fresh:
        return []

    states = store.load_states(sorted({e.subscriber_id for e in fresh}))
    found: list[Anomaly] = []
    for e in fresh:  # in partition order, so per-subscriber order is kept
        v = evaluate(states[e.subscriber_id], e.mb_used,
                     alpha=settings.ewma_alpha, z_threshold=settings.z_threshold,
                     warmup=settings.warmup_events, min_value=settings.min_anomaly_mb)
        states[e.subscriber_id] = v.new_state
        if v.is_anomaly:
            found.append(Anomaly(event_id=e.event_id, subscriber_id=e.subscriber_id,
                                 tower_id=e.tower_id, mb_used=e.mb_used,
                                 expected_mb=v.expected, z_score=v.z_score, ts=e.ts))

    store.save_states(states, found)
    metrics.EVENTS_PROCESSED.labels(SERVICE).inc(len(fresh))
    metrics.ANOMALIES.inc(len(found))
    return found


def publish(producer: Producer, topic: str, anomalies: list[Anomaly]) -> None:
    for a in anomalies:
        producer.produce(topic, key=a.subscriber_id, value=a.to_json().encode())
    producer.poll(0)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    s = get_settings()
    start_http_server(s.metrics_port)
    store = Store.from_url(s.redis_url)
    consumer = make_consumer(s.kafka_bootstrap, SERVICE, s.usage_topic)
    producer = make_producer(s.kafka_bootstrap)

    def handle(events):
        found = process_batch(store, events, s)
        if found:
            publish(producer, s.anomaly_topic, found)
            log.info("flagged %d anomalies", len(found))

    log.info("detector started (z>=%.1f, warmup=%d)", s.z_threshold, s.warmup_events)
    try:
        run_batch_consumer(consumer, SERVICE, handle, s.batch_size)
    finally:
        producer.flush(5)


if __name__ == "__main__":
    main()
