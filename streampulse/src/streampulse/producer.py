"""Producer service: streams simulated usage events into Kafka at a fixed rate."""
from __future__ import annotations

import logging
import signal
import time

from prometheus_client import start_http_server

from . import metrics
from .config import get_settings
from .kafka_io import ensure_topics, make_producer
from .simulator import UsageSimulator

log = logging.getLogger("producer")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    s = get_settings()
    start_http_server(s.metrics_port)
    ensure_topics(s.kafka_bootstrap, [s.usage_topic, s.anomaly_topic], s.topic_partitions)

    producer = make_producer(s.kafka_bootstrap)
    sim = UsageSimulator(s.num_subscribers, s.num_towers, s.spike_probability)

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    def on_delivery(err, _msg):
        if err:
            metrics.PRODUCE_ERRORS.inc()
            log.error("delivery failed: %s", err)
        else:
            metrics.EVENTS_PRODUCED.inc()

    # Send in 100 ms ticks to hold the target rate without busy-waiting.
    per_tick = max(1, s.events_per_sec // 10)
    log.info("producing ~%d events/sec to %s", s.events_per_sec, s.usage_topic)
    while running:
        start = time.perf_counter()
        for _ in range(per_tick):
            e = sim.next_event()
            # Key = subscriber_id -> same partition -> per-subscriber ordering.
            producer.produce(s.usage_topic, key=e.subscriber_id, value=e.to_bytes(),
                             on_delivery=on_delivery)
        producer.poll(0)
        time.sleep(max(0.0, 0.1 - (time.perf_counter() - start)))

    producer.flush(10)
    log.info("producer stopped")


if __name__ == "__main__":
    main()
