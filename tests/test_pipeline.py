"""Aggregator and detector batch logic against an in-memory Redis."""
import pytest

from streampulse import aggregator, detector
from streampulse.models import UsageEvent
from streampulse.simulator import UsageSimulator


def ev(sub="SUB1", mb=10.0, tower="T1", **kw):
    return UsageEvent(subscriber_id=sub, tower_id=tower, mb_used=mb, network="5G", **kw)


def test_aggregates_per_subscriber_and_tower(store, settings):
    aggregator.process_batch(store, [ev(mb=10), ev(mb=5.5), ev(sub="SUB2", mb=3, tower="T2")], settings)

    u = store.get_usage("SUB1")
    assert u.total_mb == pytest.approx(15.5)
    assert u.events == 2
    assert u.last_tower == "T1"
    assert store.get_tower("T1") == {"tower_id": "T1", "total_mb": 15.5, "events": 2}
    assert store.top_users(1) == [{"subscriber_id": "SUB1", "total_mb": 15.5}]


def test_redelivered_events_are_not_double_counted(store, settings):
    batch = [ev(mb=10, event_id="a"), ev(mb=20, event_id="b")]
    assert aggregator.process_batch(store, batch, settings) == 2
    # Same batch again, as after a consumer crash before commit.
    assert aggregator.process_batch(store, batch, settings) == 0
    assert store.get_usage("SUB1").total_mb == pytest.approx(30)


def test_dedupe_is_per_consumer_group(store, settings):
    batch = [ev(mb=10, event_id="x")]
    aggregator.process_batch(store, batch, settings)
    # The detector must still see an event the aggregator already processed.
    detector.process_batch(store, batch, settings)
    assert store.load_states(["SUB1"])["SUB1"].count == 1


def test_detector_flags_spike_and_persists_state(store, settings):
    normal = [ev(mb=m) for m in (20, 21, 19, 20, 22, 18, 20, 21)]
    assert detector.process_batch(store, normal, settings) == []

    found = detector.process_batch(store, [ev(mb=700, event_id="spike")], settings)
    assert [a.event_id for a in found] == ["spike"]
    assert store.list_anomalies(10)[0].event_id == "spike"
    assert store.load_states(["SUB1"])["SUB1"].count == 9


def test_detector_state_survives_restart(store, settings):
    # Baseline built in one batch, spike in a later batch = state came from Redis.
    detector.process_batch(store, [ev(mb=20) for _ in range(10)], settings)
    found = detector.process_batch(store, [ev(mb=800)], settings)
    assert len(found) == 1


def test_subscribers_have_independent_baselines(store, settings):
    heavy = [ev(sub="HEAVY", mb=500) for _ in range(10)]
    light = [ev(sub="LIGHT", mb=5) for _ in range(10)]
    detector.process_batch(store, heavy + light, settings)
    found = detector.process_batch(store, [ev(sub="HEAVY", mb=520)], settings)
    assert found == []  # normal for HEAVY, would be huge for LIGHT


def test_simulated_stream_catches_injected_spikes(store, settings):
    sim = UsageSimulator(num_subscribers=20, num_towers=5, spike_probability=0.01, seed=7)
    events = [sim.next_event() for _ in range(5000)]
    found = []
    for i in range(0, len(events), 500):
        found += detector.process_batch(store, events[i:i + 500], settings)
    assert found, "expected injected spikes to be detected"
    # Flagged usage should be far above that subscriber's normal.
    assert all(a.mb_used > 3 * a.expected_mb for a in found)
