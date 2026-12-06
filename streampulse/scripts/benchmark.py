"""End-to-end throughput benchmark.

Sends N events to Kafka as fast as possible, then waits until a consumer
group has committed offsets for all of them. Reports:
  - produce rate (events/sec Kafka accepted)
  - end-to-end rate (events/sec fully processed into Redis)

Usage (stack running via docker compose):
  python scripts/benchmark.py --events 100000 --bootstrap localhost:29092 --group aggregator
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from confluent_kafka import Consumer, TopicPartition  # noqa: E402

from streampulse.kafka_io import make_producer  # noqa: E402
from streampulse.simulator import UsageSimulator  # noqa: E402


def total_lag(bootstrap: str, group: str, topic: str) -> int:
    c = Consumer({"bootstrap.servers": bootstrap, "group.id": group, "enable.auto.commit": False})
    try:
        meta = c.list_topics(topic, timeout=10).topics[topic]
        parts = [TopicPartition(topic, p) for p in meta.partitions]
        committed = c.committed(parts, timeout=10)
        lag = 0
        for tp in committed:
            _, high = c.get_watermark_offsets(tp, timeout=10)
            done = max(tp.offset, 0)
            lag += max(0, high - done)
        return lag
    finally:
        c.close()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--events", type=int, default=100_000)
    ap.add_argument("--bootstrap", default="localhost:29092")
    ap.add_argument("--topic", default="usage-events")
    ap.add_argument("--group", default="aggregator")
    ap.add_argument("--timeout", type=float, default=300)
    a = ap.parse_args()

    sim = UsageSimulator(10_000, 200, 0.002, seed=1)
    events = [sim.next_event() for _ in range(a.events)]
    payloads = [(e.subscriber_id, e.to_bytes()) for e in events]

    p = make_producer(a.bootstrap)
    t0 = time.perf_counter()
    for key, value in payloads:
        while True:
            try:
                p.produce(a.topic, key=key, value=value)
                break
            except BufferError:  # local queue full: let librdkafka drain it
                p.poll(0.05)
        p.poll(0)
    p.flush(60)
    t_produced = time.perf_counter() - t0
    print(f"produced {a.events:,} events in {t_produced:.2f}s -> {a.events / t_produced:,.0f} events/sec")

    while True:
        lag = total_lag(a.bootstrap, a.group, a.topic)
        if lag == 0:
            break
        if time.perf_counter() - t0 > a.timeout:
            print(f"timed out with lag={lag:,}")
            return
        time.sleep(0.5)
    t_done = time.perf_counter() - t0
    print(f"group '{a.group}' processed all events in {t_done:.2f}s -> "
          f"{a.events / t_done:,.0f} events/sec end-to-end")


if __name__ == "__main__":
    main()
