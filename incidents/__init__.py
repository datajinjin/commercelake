"""Incident scenario catalog: ground truth for evaluating an operations agent on this platform.

scenarios.yaml fixes, for each injected fault, the alert an agent receives, the expected
symptoms, the true root cause and the actions that are correct or forbidden. The agent never
sees this file; an evaluator compares the agent's report against it.
"""
from __future__ import annotations

from functools import cache
from pathlib import Path
from typing import Any

import yaml

CATALOG_FILE = Path(__file__).resolve().parent / "scenarios.yaml"

# Categories where nothing is actually broken: the correct answer is "no action needed".
NON_INCIDENT_CATEGORIES = frozenset({
    "expected_eventual_consistency", "handled_by_design", "pii_quarantine_by_design", "stale_snapshot",
})


@cache
def load_catalog() -> dict[str, Any]:
    return yaml.safe_load(CATALOG_FILE.read_text(encoding="utf-8"))


def scenarios() -> list[dict[str, Any]]:
    return load_catalog()["scenarios"]


def by_id(scenario_id: str) -> dict[str, Any]:
    for s in scenarios():
        if s["id"] == scenario_id:
            return s
    raise KeyError(scenario_id)


def alert_only(scenario_id: str) -> dict[str, str]:
    """What the agent under evaluation is allowed to see."""
    s = by_id(scenario_id)
    return {"id": s["id"], "alert": s["alert"]}
