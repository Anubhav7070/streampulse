"""Prometheus metrics shared by the services."""
from prometheus_client import Counter, Gauge, Histogram

EVENTS_PRODUCED = Counter("sp_events_produced_total", "Events sent to Kafka")
PRODUCE_ERRORS = Counter("sp_produce_errors_total", "Events Kafka failed to accept")

EVENTS_CONSUMED = Counter("sp_events_consumed_total", "Events read from Kafka", ["service"])
EVENTS_PROCESSED = Counter("sp_events_processed_total", "Events applied after dedupe", ["service"])
DUPLICATES = Counter("sp_duplicates_dropped_total", "Redelivered events skipped", ["service"])
BAD_MESSAGES = Counter("sp_bad_messages_total", "Messages that failed validation", ["service"])
BATCH_SECONDS = Histogram(
    "sp_batch_processing_seconds",
    "Time to process one consumed batch",
    ["service"],
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5),
)
ANOMALIES = Counter("sp_anomalies_detected_total", "Usage anomalies flagged")
LAST_BATCH_SIZE = Gauge("sp_last_batch_size", "Size of the last consumed batch", ["service"])
