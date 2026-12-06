import fakeredis
import pytest

from streampulse.config import Settings
from streampulse.store import Store


@pytest.fixture
def store():
    return Store(fakeredis.FakeRedis(decode_responses=True))


@pytest.fixture
def settings():
    return Settings(warmup_events=5, z_threshold=4.0, min_anomaly_mb=50.0, ewma_alpha=0.1)
