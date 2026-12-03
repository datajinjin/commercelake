"""The incident catalog must only reference things that exist in this repository."""
import re
from pathlib import Path

import pytest

from incidents import NON_INCIDENT_CATEGORIES, alert_only, load_catalog, scenarios
from quality.rules import RULES

ROOT = Path(__file__).resolve().parents[2]
CATALOG = load_catalog()
SCENARIOS = scenarios()
IDS = [s["id"] for s in SCENARIOS]
MAKE_TARGETS = set(re.findall(r"^([a-z][a-z0-9-]*):", (ROOT / "Makefile").read_text(), re.MULTILINE))
ENV_KEYS = set(re.findall(r"^([A-Z_]+)=", (ROOT / ".env.example").read_text(), re.MULTILINE)) | set(
    re.findall(r"^\s+([A-Z_]+): \$\{", (ROOT / "docker-compose.yml").read_text(), re.MULTILINE))
CONSISTENCY_SQL = (ROOT / "quality" / "consistency_job.py").read_text()
REQUIRED_FIELDS = {"id", "title", "is_incident", "category", "difficulty", "inject", "alert", "references",
                   "expected_symptoms", "ground_truth", "required_evidence", "correct_actions",
                   "forbidden_actions", "confusable_with"}


def test_ids_are_unique_and_sequential():
    assert IDS == [f"INC-{i:02d}" for i in range(1, len(IDS) + 1)]


def test_catalog_has_enough_non_incidents():
    # An agent that calls everything an incident must not score well.
    incidents = sum(s["is_incident"] for s in SCENARIOS)
    assert incidents >= 3 and len(SCENARIOS) - incidents >= 3


@pytest.mark.parametrize("s", SCENARIOS, ids=IDS)
def test_required_fields(s):
    assert REQUIRED_FIELDS <= set(s), REQUIRED_FIELDS - set(s)
    assert s["difficulty"] in {"easy", "medium", "hard"}
    for key in ("expected_symptoms", "required_evidence", "correct_actions", "forbidden_actions"):
        assert s[key], f"{s['id']}.{key} is empty"
    assert s["ground_truth"]["root_cause"].strip()
    assert s["ground_truth"]["responsible"] in {"source_system", "pipeline", "config", "by_design"}


@pytest.mark.parametrize("s", SCENARIOS, ids=IDS)
def test_category_matches_is_incident(s):
    assert s["category"] in CATALOG["categories"]
    assert s["is_incident"] == (s["category"] not in NON_INCIDENT_CATEGORIES)


@pytest.mark.parametrize("s", SCENARIOS, ids=IDS)
def test_injection_uses_existing_make_targets_and_env(s):
    inject = s["inject"]
    assert set(inject.get("make", [])) <= MAKE_TARGETS, set(inject.get("make", [])) - MAKE_TARGETS
    assert set(inject.get("env", {})) <= ENV_KEYS, set(inject.get("env", {})) - ENV_KEYS
    assert all(isinstance(v, str) for v in inject.get("env", {}).values()), "env values must be strings"


@pytest.mark.parametrize("s", SCENARIOS, ids=IDS)
def test_references_exist(s):
    ref = s["references"]
    assert set(ref.get("dq_rules", [])) <= set(RULES)
    for reason in ref.get("consistency_reasons", []):
        assert f"|{reason}'" in CONSISTENCY_SQL, reason
    assert set(ref.get("make", [])) <= MAKE_TARGETS
    assert set(ref.get("env", [])) <= ENV_KEYS
    for path in ref.get("scripts", []):
        assert (ROOT / path).exists(), path
    for dag in ref.get("dags", []):
        assert (ROOT / "airflow" / "dags" / f"{dag}.py").exists(), dag


@pytest.mark.parametrize("s", SCENARIOS, ids=IDS)
def test_confusable_scenarios_exist(s):
    assert set(s["confusable_with"]) <= set(IDS) - {s["id"]}


def test_alert_only_hides_ground_truth():
    assert set(alert_only("INC-01")) == {"id", "alert"}
