"""Arrival-lag statistics and grace-window derivation (pure).

grace = max(floor, P99 * safety_factor). The window is derived from measured lag, not guessed:
benchmarks/arrival_lag/measure.py writes benchmarks/results/arrival_lag.json, which the
consistency job reads unless GRACE_WINDOW_MS overrides it.
"""
from __future__ import annotations

import json
import math
from collections.abc import Iterable
from pathlib import Path

DEFAULT_GRACE_MS = 300_000
RESULTS_FILE = Path(__file__).resolve().parents[1] / "benchmarks" / "results" / "arrival_lag.json"


def percentile(values: Iterable[float], pct: float) -> float:
    """Nearest-rank percentile (pct in (0, 100])."""
    ordered = sorted(values)
    if not ordered:
        raise ValueError("percentile of empty sequence")
    if not 0 < pct <= 100:
        raise ValueError("pct must be in (0, 100]")
    rank = math.ceil(pct / 100 * len(ordered))
    return ordered[rank - 1]


def lag_summary(lags_ms: Iterable[float]) -> dict:
    vals = list(lags_ms)
    if not vals:
        return {"count": 0}
    return {"count": len(vals), "p50_ms": percentile(vals, 50), "p95_ms": percentile(vals, 95),
            "p99_ms": percentile(vals, 99), "max_ms": max(vals)}


def recommend_grace_ms(p99_ms: float, safety_factor: float = 2.0, floor_ms: int = 60_000) -> int:
    return int(max(floor_ms, math.ceil(p99_ms * safety_factor)))


def resolve_grace_ms(env_value: str | None, results_file: Path = RESULTS_FILE,
                     default_ms: int = DEFAULT_GRACE_MS) -> tuple[int, str]:
    """Priority: explicit env override > measured results file > documented default."""
    if env_value:
        return int(env_value), "env:GRACE_WINDOW_MS"
    if results_file.exists():
        data = json.loads(results_file.read_text())
        if "recommended_grace_ms" in data:
            return int(data["recommended_grace_ms"]), f"measured:{results_file.name}"
    return default_ms, "default"
