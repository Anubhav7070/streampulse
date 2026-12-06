import pytest
from fastapi.testclient import TestClient

from streampulse import aggregator, detector
from streampulse.api import app, get_store
from streampulse.models import UsageEvent


@pytest.fixture
def client(store):
    app.dependency_overrides[get_store] = lambda: store
    yield TestClient(app)
    app.dependency_overrides.clear()


def ev(sub, mb, tower="T1"):
    return UsageEvent(subscriber_id=sub, tower_id=tower, mb_used=mb, network="4G")


def test_health(client):
    assert client.get("/health").json() == {"status": "ok"}


def test_usage_lookup_and_404(client, store, settings):
    aggregator.process_batch(store, [ev("SUB1", 12.5)], settings)
    r = client.get("/usage/SUB1")
    assert r.status_code == 200
    assert r.json()["total_mb"] == 12.5
    assert client.get("/usage/NOPE").status_code == 404


def test_top_users_order_and_limit(client, store, settings):
    aggregator.process_batch(store, [ev("A", 5), ev("B", 50), ev("C", 20)], settings)
    r = client.get("/usage/top", params={"limit": 2})
    assert [x["subscriber_id"] for x in r.json()] == ["B", "C"]


def test_top_users_validates_limit(client):
    assert client.get("/usage/top", params={"limit": 0}).status_code == 422
    assert client.get("/usage/top", params={"limit": 1000}).status_code == 422


def test_tower_lookup(client, store, settings):
    aggregator.process_batch(store, [ev("A", 5, "T9"), ev("B", 7, "T9")], settings)
    assert client.get("/towers/T9").json() == {"tower_id": "T9", "total_mb": 12.0, "events": 2}
    assert client.get("/towers/T0").status_code == 404


def test_anomalies_endpoint(client, store, settings):
    detector.process_batch(store, [ev("S", 20) for _ in range(10)] + [ev("S", 900)], settings)
    body = client.get("/anomalies").json()
    assert len(body) == 1 and body[0]["subscriber_id"] == "S"


def test_metrics_exposed(client):
    r = client.get("/metrics/")
    assert r.status_code == 200
    assert "python_info" in r.text
