"""The Kafka batch loop, tested with a fake consumer (no broker needed)."""
import signal

import pytest

from streampulse.kafka_io import run_batch_consumer
from streampulse.models import UsageEvent


class FakeMsg:
    def __init__(self, value, offset):
        self._v, self._o = value, offset

    def error(self):
        return None

    def value(self):
        return self._v

    def offset(self):
        return self._o


class FakeConsumer:
    def __init__(self, batches):
        self.batches = list(batches)
        self.commits = 0
        self.closed = False

    def consume(self, num_messages, timeout):
        if not self.batches:
            signal.raise_signal(signal.SIGTERM)  # simulate pod shutdown
            return []
        return self.batches.pop(0)

    def commit(self, asynchronous):
        self.commits += 1

    def close(self):
        self.closed = True


def good(offset):
    e = UsageEvent(subscriber_id="S", tower_id="T", mb_used=1, network="4G")
    return FakeMsg(e.to_bytes(), offset)


def test_commits_once_per_batch_and_closes_on_sigterm():
    c = FakeConsumer([[good(0), good(1)], [good(2)]])
    seen = []
    run_batch_consumer(c, "t", seen.append, batch_size=10)
    assert [len(b) for b in seen] == [2, 1]
    assert c.commits == 2
    assert c.closed


def test_malformed_message_is_skipped_not_fatal():
    c = FakeConsumer([[good(0), FakeMsg(b"garbage", 1), good(2)]])
    seen = []
    run_batch_consumer(c, "t", seen.append, batch_size=10)
    assert len(seen[0]) == 2
    assert c.commits == 1


def test_no_commit_if_processing_fails():
    c = FakeConsumer([[good(0)]])

    def boom(_):
        raise RuntimeError("redis down")

    with pytest.raises(RuntimeError):
        run_batch_consumer(c, "t", boom, batch_size=10)
    assert c.commits == 0  # batch will be re-read after restart
    assert c.closed
