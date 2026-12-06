"""Runtime configuration, read from environment variables.

Every service reads the same settings so one ConfigMap (Kubernetes) or one
`.env` (Docker Compose) configures the whole system.
"""
from __future__ import annotations

import os
from dataclasses import dataclass


def _int(name: str, default: int) -> int:
    return int(os.getenv(name, default))


def _float(name: str, default: float) -> float:
    return float(os.getenv(name, default))


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    usage_topic: str = os.getenv("USAGE_TOPIC", "usage-events")
    anomaly_topic: str = os.getenv("ANOMALY_TOPIC", "usage-anomalies")
    topic_partitions: int = _int("TOPIC_PARTITIONS", 6)

    redis_url: str = os.getenv("REDIS_URL", "redis://localhost:6379/0")

    # Producer / simulator
    events_per_sec: int = _int("EVENTS_PER_SEC", 500)
    num_subscribers: int = _int("NUM_SUBSCRIBERS", 10_000)
    num_towers: int = _int("NUM_TOWERS", 200)
    spike_probability: float = _float("SPIKE_PROBABILITY", 0.002)

    # Anomaly detection (EWMA z-score)
    ewma_alpha: float = _float("EWMA_ALPHA", 0.1)
    z_threshold: float = _float("Z_THRESHOLD", 4.0)
    warmup_events: int = _int("WARMUP_EVENTS", 10)
    min_anomaly_mb: float = _float("MIN_ANOMALY_MB", 50.0)

    # Consumers
    batch_size: int = _int("BATCH_SIZE", 500)
    dedupe_ttl_sec: int = _int("DEDUPE_TTL_SEC", 3600)
    metrics_port: int = _int("METRICS_PORT", 8000)


def get_settings() -> Settings:
    return Settings()
