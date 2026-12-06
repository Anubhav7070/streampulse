"""Aggregator service: keeps live per-subscriber and per-tower usage totals."""
from __future__ import annotations

import logging

from prometheus_client import start_http_server

from . import metrics
from .config import Settings, get_settings
from .kafka_io import make_consumer, run_batch_consumer
from .models import UsageEvent
from .store import Store

SERVICE = "aggregator"
log = logging.getLogger(SERVICE)


def process_batch(store: Store, events: list[UsageEvent], settings: Settings) -> int:
    fresh = store.filter_unseen(SERVICE, events, settings.dedupe_ttl_sec)
    metrics.DUPLICATES.labels(SERVICE).inc(len(events) - len(fresh))
    n = store.record_usage(fresh)
    metrics.EVENTS_PROCESSED.labels(SERVICE).inc(n)
    return n


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    s = get_settings()
    start_http_server(s.metrics_port)
    store = Store.from_url(s.redis_url)
    consumer = make_consumer(s.kafka_bootstrap, SERVICE, s.usage_topic)
    log.info("aggregator started")
    run_batch_consumer(consumer, SERVICE, lambda ev: process_batch(store, ev, s), s.batch_size)


if __name__ == "__main__":
    main()
