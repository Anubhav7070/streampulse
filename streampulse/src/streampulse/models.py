"""Event and response schemas shared by every service."""
from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime

from pydantic import BaseModel, Field


class UsageEvent(BaseModel):
    """One data-usage record from a subscriber session (simplified CDR)."""

    event_id: str = Field(default_factory=lambda: uuid.uuid4().hex)
    subscriber_id: str = Field(min_length=1)
    tower_id: str = Field(min_length=1)
    mb_used: float = Field(ge=0)
    network: str = Field(pattern="^(4G|5G)$")
    ts: datetime = Field(default_factory=lambda: datetime.now(UTC))

    def to_bytes(self) -> bytes:
        return self.model_dump_json().encode()

    @classmethod
    def from_bytes(cls, raw: bytes) -> UsageEvent:
        return cls.model_validate_json(raw)


class Anomaly(BaseModel):
    event_id: str
    subscriber_id: str
    tower_id: str
    mb_used: float
    expected_mb: float
    z_score: float
    ts: datetime

    def to_json(self) -> str:
        return self.model_dump_json()

    @classmethod
    def from_json(cls, raw: str | bytes) -> Anomaly:
        return cls.model_validate(json.loads(raw))


class SubscriberUsage(BaseModel):
    subscriber_id: str
    total_mb: float
    events: int
    last_tower: str | None = None
    last_seen: str | None = None
