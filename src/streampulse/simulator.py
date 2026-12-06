"""Generates realistic-looking subscriber usage events.

Each subscriber gets a stable personal baseline, so the anomaly detector has
something real to learn. A small fraction of events are spikes (e.g. a
hijacked SIM or a runaway app) that the detector should catch.
"""
from __future__ import annotations

import random

from .models import UsageEvent


class UsageSimulator:
    def __init__(self, num_subscribers: int, num_towers: int,
                 spike_probability: float, seed: int | None = None):
        self.rng = random.Random(seed)
        self.subs = [f"SUB{i:07d}" for i in range(num_subscribers)]
        self.towers = [f"TWR{i:04d}" for i in range(num_towers)]
        self.spike_probability = spike_probability
        # Personal baseline MB per session, log-normal like real usage.
        self.baseline = {s: self.rng.lognormvariate(2.5, 0.6) for s in self.subs}
        self.home_tower = {s: self.rng.choice(self.towers) for s in self.subs}
        self.network = {s: "5G" if self.rng.random() < 0.4 else "4G" for s in self.subs}

    def next_event(self) -> UsageEvent:
        sub = self.rng.choice(self.subs)
        base = self.baseline[sub]
        mb = max(0.0, self.rng.gauss(base, base * 0.2))
        if self.rng.random() < self.spike_probability:
            mb *= self.rng.uniform(15, 40)
        tower = self.home_tower[sub] if self.rng.random() < 0.8 else self.rng.choice(self.towers)
        return UsageEvent(subscriber_id=sub, tower_id=tower,
                          mb_used=round(mb, 3), network=self.network[sub])
