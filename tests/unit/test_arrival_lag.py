import json

import pytest

from quality.arrival_lag import DEFAULT_GRACE_MS, lag_summary, percentile, recommend_grace_ms, resolve_grace_ms


def test_nearest_rank_percentiles():
    vals = list(range(1, 101))
    assert (percentile(vals, 50), percentile(vals, 95), percentile(vals, 99), percentile(vals, 100)) == (50, 95, 99, 100)
    with pytest.raises(ValueError):
        percentile([], 50)


def test_summary():
    s = lag_summary([5, 1, 3])
    assert s == {"count": 3, "p50_ms": 3, "p95_ms": 5, "p99_ms": 5, "max_ms": 5}
    assert lag_summary([]) == {"count": 0}


def test_grace_from_p99_with_floor():
    assert recommend_grace_ms(10_000) == 60_000
    assert recommend_grace_ms(45_000, safety_factor=2.0) == 90_000


def test_resolution_priority(tmp_path):
    f = tmp_path / "arrival_lag.json"
    assert resolve_grace_ms(None, f) == (DEFAULT_GRACE_MS, "default")
    f.write_text(json.dumps({"recommended_grace_ms": 123_000}))
    assert resolve_grace_ms(None, f) == (123_000, "measured:arrival_lag.json")
    assert resolve_grace_ms("5000", f) == (5000, "env:GRACE_WINDOW_MS")
