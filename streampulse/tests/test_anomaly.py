import pytest

from streampulse.anomaly import EwmaState, evaluate


def feed(values, **kw):
    state, verdicts = EwmaState(), []
    for v in values:
        r = evaluate(state, v, **kw)
        verdicts.append(r)
        state = r.new_state
    return state, verdicts


def test_first_event_sets_baseline():
    r = evaluate(EwmaState(), 20.0)
    assert not r.is_anomaly
    assert r.new_state == EwmaState(mean=20.0, var=0.0, count=1)


def test_steady_usage_is_never_flagged():
    _, verdicts = feed([20, 21, 19, 20, 22, 18, 20, 21, 19, 20] * 5)
    assert not any(v.is_anomaly for v in verdicts)


def test_spike_after_warmup_is_flagged():
    _, verdicts = feed([20, 21, 19, 20, 22, 18, 20, 21, 19, 20, 21, 20, 600])
    assert verdicts[-1].is_anomaly
    assert verdicts[-1].z_score > 4
    assert 18 < verdicts[-1].expected < 23


def test_spike_during_warmup_is_ignored():
    _, verdicts = feed([20, 21, 600], warmup=10)
    assert not verdicts[-1].is_anomaly


def test_small_absolute_spike_is_ignored():
    # 10x jump, but only 15 MB: not worth alerting on.
    _, verdicts = feed([1.5] * 20 + [15.0], min_value=50.0)
    assert not verdicts[-1].is_anomaly


def test_check_happens_before_update():
    state, _ = feed([20.0] * 20)
    r = evaluate(state, 600.0)
    assert r.expected == pytest.approx(20.0)
    assert r.new_state.mean > 20.0


def test_baseline_adapts_to_new_normal():
    # A user who permanently moves to heavier usage stops being flagged.
    _, verdicts = feed([20.0] * 20 + [200.0] * 60)
    assert not any(v.is_anomaly for v in verdicts[-10:])


@pytest.mark.parametrize("alpha", [0, -0.1, 1.5])
def test_rejects_bad_alpha(alpha):
    with pytest.raises(ValueError):
        evaluate(EwmaState(), 1.0, alpha=alpha)


def test_rejects_negative_usage():
    with pytest.raises(ValueError):
        evaluate(EwmaState(), -1.0)
