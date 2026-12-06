# StreamPulse — Real-Time Telecom Usage Analytics

An event-driven system that streams subscriber data-usage events through **Apache Kafka**, keeps live per-subscriber and per-tower totals in **Redis**, flags sudden usage spikes in real time, and serves everything through a **FastAPI** REST API. Runs locally with **Docker Compose** or on **Kubernetes** with autoscaling, and is monitored with **Prometheus**.

## Architecture

```mermaid
flowchart LR
    P[producer<br/>simulated CDR events] -->|key = subscriber_id| K[(Kafka<br/>usage-events<br/>6 partitions)]
    K -->|group: aggregator| A1[aggregator pod 1]
    K -->|group: aggregator| A2[aggregator pod 2..6]
    K -->|group: detector| D[anomaly detector]
    A1 & A2 --> R[(Redis)]
    D --> R
    D -->|alerts| KA[(Kafka<br/>usage-anomalies)]
    R --> API[FastAPI<br/>REST API]
    PR[Prometheus] -.scrapes /metrics.-> P & A1 & A2 & D & API
```

| Service | What it does |
|---|---|
| `producer` | Generates realistic usage events (each subscriber has a personal baseline; ~0.2% are injected spikes) and sends them to Kafka at a fixed rate. |
| `aggregator` | Consumer group `aggregator`. Updates running totals per subscriber and per tower, plus a top-users leaderboard. Runs as 2–6 replicas. |
| `detector` | Consumer group `detector`. Learns each subscriber's normal usage with an EWMA and flags events far above it. Publishes alerts to `usage-anomalies`. |
| `api` | Read-only REST API over Redis. Never touches Kafka, so it stays fast and scales on its own. |

## Design decisions and trade-offs

**Partition key = `subscriber_id`.** All events for one subscriber go to one partition, so they are processed in order by exactly one consumer. The detector's per-subscriber state is therefore never updated by two pods at once, so no locks are needed. Trade-off: one very heavy subscriber cannot be spread across pods (a "hot partition").

**Two consumer groups on one topic.** The aggregator and detector each read every event independently. Adding a new kind of processing means adding a new group, with no change to the producer.

**At-least-once delivery + idempotent processing.** Auto-commit is off. Offsets are committed only after Redis is updated, so a crash never loses events. The cost is that after a crash some events are delivered again. Each event has a unique `event_id`, and `SET NX` with a TTL in Redis drops those repeats, so totals are never double-counted. This gives exactly-once *results* without Kafka transactions.

**Scaling limit = partition count.** In one consumer group, each partition is read by only one consumer. With 6 partitions, a 7th aggregator pod would sit idle, so the autoscaler's `maxReplicas` is 6. To scale further, add partitions.

**EWMA instead of a fixed window.** Only `(mean, variance, count)` is stored per subscriber: O(1) memory, so millions of subscribers fit in Redis. Recent behaviour counts more, so the baseline adapts when a user's habits change. The score is computed *before* the baseline is updated, so a spike cannot hide by first raising the mean. A minimum std (25% of the mean) and a warm-up period stop false alarms on new or very steady users.

**Batching.** Consumers read up to 500 messages at a time and write to Redis in one pipeline, cutting network round trips per event.

**Producer safety.** `acks=all` and `enable.idempotence=true` mean Kafka does not lose or duplicate messages when the producer retries.

**Graceful shutdown.** On `SIGTERM` (pod stop, scale-down), consumers finish the current batch, commit, and leave the group cleanly, which makes the rebalance faster.

## Run with Docker Compose

```bash
docker compose up --build
```

- API: http://localhost:8080/docs
- Prometheus: http://localhost:9090
- Kafka from the host: `localhost:29092`

```bash
curl localhost:8080/usage/top?limit=5
curl localhost:8080/usage/SUB0000042
curl localhost:8080/towers/TWR0007
curl localhost:8080/anomalies?limit=10
```

Useful Prometheus queries:

```
rate(sp_events_processed_total[1m])          # events/sec per service
histogram_quantile(0.95, rate(sp_batch_processing_seconds_bucket[1m]))
sp_anomalies_detected_total
```

## Run on Kubernetes (kind or minikube)

```bash
docker build -t streampulse:latest .
kind create cluster --name streampulse          # or: minikube start
kind load docker-image streampulse:latest --name streampulse   # minikube: minikube image load streampulse:latest

# The autoscaler needs CPU metrics:
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml
# (on kind, add --kubelet-insecure-tls to the metrics-server args)

kubectl apply -f k8s/
kubectl -n streampulse get pods,hpa
kubectl -n streampulse port-forward svc/api 8080:8080
```

Watch the autoscaler react by raising the load:

```bash
kubectl -n streampulse set env deploy/producer EVENTS_PER_SEC=5000
kubectl -n streampulse get hpa aggregator -w
```

## Tests and CI

```bash
pip install -r requirements-dev.txt
ruff check .
pytest -v
```

The suite covers the anomaly maths, aggregation, duplicate handling, detector state across restarts, the API, the event schema, and the Kafka batch loop (commit only after success, skip malformed messages, clean shutdown) using a fake consumer. GitHub Actions runs lint and tests, builds the Docker image, and validates the Kubernetes manifests on every push.

## Benchmark

With the Compose stack running, stop the built-in producer first so only benchmark events are counted:

```bash
docker compose stop producer
```

Then:

```bash
python scripts/benchmark.py --events 100000 --bootstrap localhost:29092 --group aggregator
```

It reports how fast Kafka accepted the events and how fast the aggregator group fully processed them (measured by consumer lag reaching zero).

## Project layout

```
src/streampulse/
  producer.py     aggregator.py   detector.py   api.py
  anomaly.py      # pure EWMA detector
  store.py        # all Redis keys and access
  kafka_io.py     # topic setup, producer config, batch consumer loop
  simulator.py    models.py   config.py   metrics.py
tests/            k8s/   prometheus/   scripts/benchmark.py
```

## What I would add next

- 3 Kafka brokers with replication factor 3, and Redis with a replica
- A dead-letter topic for malformed messages instead of dropping them
- Scale consumers on consumer lag (KEDA) instead of CPU
- Schema Registry (Avro/Protobuf) so event formats can evolve safely
