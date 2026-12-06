"""Read API over the live aggregates in Redis.

The API never talks to Kafka. It only reads Redis, so it stays fast and can be
scaled independently of the stream processors.
"""
from __future__ import annotations

from functools import lru_cache
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Query
from prometheus_client import make_asgi_app

from .config import get_settings
from .models import Anomaly, SubscriberUsage
from .store import Store

app = FastAPI(title="StreamPulse API", version="1.0.0")
app.mount("/metrics", make_asgi_app())


@lru_cache
def _store() -> Store:
    return Store.from_url(get_settings().redis_url)


def get_store() -> Store:
    return _store()


StoreDep = Annotated[Store, Depends(get_store)]


@app.get("/health")
def health(store: StoreDep):
    try:
        store.ping()
    except Exception as e:
        raise HTTPException(503, f"redis unavailable: {e}") from e
    return {"status": "ok"}


@app.get("/usage/top")
def top_users(store: StoreDep, limit: Annotated[int, Query(ge=1, le=100)] = 10):
    return store.top_users(limit)


@app.get("/usage/{subscriber_id}", response_model=SubscriberUsage)
def usage(subscriber_id: str, store: StoreDep):
    u = store.get_usage(subscriber_id)
    if u is None:
        raise HTTPException(404, "subscriber not found")
    return u


@app.get("/towers/{tower_id}")
def tower(tower_id: str, store: StoreDep):
    t = store.get_tower(tower_id)
    if t is None:
        raise HTTPException(404, "tower not found")
    return t


@app.get("/anomalies", response_model=list[Anomaly])
def anomalies(store: StoreDep, limit: Annotated[int, Query(ge=1, le=500)] = 50):
    return store.list_anomalies(limit)
