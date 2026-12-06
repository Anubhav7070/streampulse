import pytest
from pydantic import ValidationError

from streampulse.models import UsageEvent


def test_roundtrip_bytes():
    e = UsageEvent(subscriber_id="S1", tower_id="T1", mb_used=1.5, network="5G")
    assert UsageEvent.from_bytes(e.to_bytes()) == e


def test_each_event_gets_unique_id():
    a = UsageEvent(subscriber_id="S", tower_id="T", mb_used=1, network="4G")
    b = UsageEvent(subscriber_id="S", tower_id="T", mb_used=1, network="4G")
    assert a.event_id != b.event_id


@pytest.mark.parametrize("bad", [
    {"mb_used": -1},
    {"network": "3G"},
    {"subscriber_id": ""},
])
def test_rejects_invalid_events(bad):
    data = {"subscriber_id": "S", "tower_id": "T", "mb_used": 1, "network": "4G", **bad}
    with pytest.raises(ValidationError):
        UsageEvent(**data)


def test_rejects_malformed_bytes():
    with pytest.raises(ValidationError):
        UsageEvent.from_bytes(b"{not json")
