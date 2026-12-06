"""Streaming anomaly detection with an exponentially weighted moving average.

Why EWMA and not a fixed window?
- O(1) memory per subscriber: only (mean, variance, count) is stored, so
  10 lakh subscribers cost a few MB in Redis instead of full histories.
- Recent behaviour counts more, so the baseline adapts when a user's habits
  change (e.g. moves from 4G to 5G).

The detector is a pure function so it can be unit-tested without Kafka/Redis.
"""
from __future__ import annotations

import math
from dataclasses import dataclass


@dataclass(frozen=True)
class EwmaState:
    mean: float = 0.0
    var: float = 0.0
    count: int = 0


@dataclass(frozen=True)
class Verdict:
    is_anomaly: bool
    z_score: float
    expected: float
    new_state: EwmaState


def evaluate(
    state: EwmaState,
    value: float,
    *,
    alpha: float = 0.1,
    z_threshold: float = 4.0,
    warmup: int = 10,
    min_value: float = 50.0,
) -> Verdict:
    """Score `value` against the subscriber's baseline, then update the baseline.

    The check happens *before* the update so a spike cannot hide itself by
    first inflating the mean it is compared against.
    """
    if not 0 < alpha <= 1:
        raise ValueError("alpha must be in (0, 1]")
    if value < 0:
        raise ValueError("value must be non-negative")

    if state.count == 0:
        return Verdict(False, 0.0, value, EwmaState(mean=value, var=0.0, count=1))

    std = math.sqrt(state.var)
    # Floor the std. Early on (few events) the EWMA variance is underestimated,
    # and a perfectly steady user would turn every small wobble into a huge
    # z-score. Assuming at least 25% natural variation removes those false alarms.
    std = max(std, 0.25 * state.mean, 1.0)
    z = (value - state.mean) / std

    is_anomaly = state.count >= warmup and z >= z_threshold and value >= min_value

    # Standard incremental EWMA mean/variance update.
    diff = value - state.mean
    incr = alpha * diff
    new_mean = state.mean + incr
    new_var = (1 - alpha) * (state.var + diff * incr)

    return Verdict(
        is_anomaly=is_anomaly,
        z_score=round(z, 3),
        expected=round(state.mean, 3),
        new_state=EwmaState(mean=new_mean, var=new_var, count=state.count + 1),
    )
