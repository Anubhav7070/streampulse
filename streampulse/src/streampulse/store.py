"""Redis access layer. All key names live here so services never disagree.

Key layout
----------
usage:{subscriber}     HASH  total_mb, events, last_tower, last_seen
usage:top              ZSET  subscriber -> total_mb (leaderboard)
tower:{tower}          HASH  total_mb, events
ewma:{subscriber}      HASH  mean, var, count   (detector state)
anomalies              LIST  newest-first JSON, capped
seen:{group}:{event}   STR   dedupe marker with TTL
"""
from __future__ import annotations

from collections.abc import Iterable

import redis

from .anomaly import EwmaState
from .models import Anomaly, SubscriberUsage, UsageEvent

ANOMALY_LIST_CAP = 1000


class Store:
    def __init__(self, client: redis.Redis):
        self.r = client

    @classmethod
    def from_url(cls, url: str) -> Store:
        return cls(redis.Redis.from_url(url, decode_responses=True))

    def ping(self) -> bool:
        return bool(self.r.ping())

    # ---------- dedupe (makes at-least-once delivery safe) ----------
    def filter_unseen(self, group: str, events: list[UsageEvent], ttl: int) -> list[UsageEvent]:
        """Return only events this consumer group has not processed yet.

        Kafka gives at-least-once delivery: after a crash or rebalance some
        messages are re-delivered. SET NX lets us drop those duplicates so
        totals are never double-counted.
        """
        if not events:
            return []
        pipe = self.r.pipeline(transaction=False)
        for e in events:
            pipe.set(f"seen:{group}:{e.event_id}", 1, nx=True, ex=ttl)
        flags = pipe.execute()
        return [e for e, fresh in zip(events, flags, strict=True) if fresh]

    # ---------- aggregation ----------
    def record_usage(self, events: Iterable[UsageEvent]) -> int:
        pipe = self.r.pipeline(transaction=True)
        n = 0
        for e in events:
            ukey = f"usage:{e.subscriber_id}"
            pipe.hincrbyfloat(ukey, "total_mb", e.mb_used)
            pipe.hincrby(ukey, "events", 1)
            pipe.hset(ukey, mapping={"last_tower": e.tower_id, "last_seen": e.ts.isoformat()})
            pipe.zincrby("usage:top", e.mb_used, e.subscriber_id)
            tkey = f"tower:{e.tower_id}"
            pipe.hincrbyfloat(tkey, "total_mb", e.mb_used)
            pipe.hincrby(tkey, "events", 1)
            n += 1
        if n:
            pipe.execute()
        return n

    def get_usage(self, subscriber_id: str) -> SubscriberUsage | None:
        data = self.r.hgetall(f"usage:{subscriber_id}")
        if not data:
            return None
        return SubscriberUsage(
            subscriber_id=subscriber_id,
            total_mb=round(float(data.get("total_mb", 0)), 3),
            events=int(data.get("events", 0)),
            last_tower=data.get("last_tower"),
            last_seen=data.get("last_seen"),
        )

    def top_users(self, limit: int) -> list[dict]:
        rows = self.r.zrevrange("usage:top", 0, limit - 1, withscores=True)
        return [{"subscriber_id": s, "total_mb": round(score, 3)} for s, score in rows]

    def get_tower(self, tower_id: str) -> dict | None:
        data = self.r.hgetall(f"tower:{tower_id}")
        if not data:
            return None
        return {
            "tower_id": tower_id,
            "total_mb": round(float(data.get("total_mb", 0)), 3),
            "events": int(data.get("events", 0)),
        }

    # ---------- detector state ----------
    def load_states(self, subscriber_ids: list[str]) -> dict[str, EwmaState]:
        pipe = self.r.pipeline(transaction=False)
        for s in subscriber_ids:
            pipe.hgetall(f"ewma:{s}")
        out = {}
        for s, data in zip(subscriber_ids, pipe.execute(), strict=True):
            out[s] = (
                EwmaState(float(data["mean"]), float(data["var"]), int(data["count"]))
                if data
                else EwmaState()
            )
        return out

    def save_states(self, states: dict[str, EwmaState], anomalies: list[Anomaly]) -> None:
        pipe = self.r.pipeline(transaction=True)
        for s, st in states.items():
            pipe.hset(f"ewma:{s}", mapping={"mean": st.mean, "var": st.var, "count": st.count})
        for a in anomalies:
            pipe.lpush("anomalies", a.to_json())
        if anomalies:
            pipe.ltrim("anomalies", 0, ANOMALY_LIST_CAP - 1)
        pipe.execute()

    def list_anomalies(self, limit: int) -> list[Anomaly]:
        return [Anomaly.from_json(x) for x in self.r.lrange("anomalies", 0, limit - 1)]
