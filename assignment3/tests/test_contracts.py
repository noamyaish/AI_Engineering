"""Offline contract tests (no Docker, no OpenAI key needed)."""
from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

ROOT = Path(__file__).resolve().parent.parent
CONTRACTS = ROOT / "contracts"


def validator(name: str) -> Draft202012Validator:
    schema = json.loads((CONTRACTS / name).read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


def example(name: str) -> dict:
    return json.loads((CONTRACTS / "examples" / name).read_text(encoding="utf-8"))


EVENT = validator("service_event.schema.json")
EVALUATION = validator("service_evaluation.schema.json")
RESULTS = validator("team_service_results.schema.json")


# --- case pack -------------------------------------------------------------

def test_case_pack_has_twenty_unique_cases_in_two_rounds():
    pack = json.loads((ROOT / "assignment_03_bank_service_cases.json").read_text(encoding="utf-8"))
    ids = [c["case_id"] for c in pack["cases"]]
    assert pack["case_pack_id"] == "BANK-SERVICE-LEAGUE-2026-V1"
    assert len(ids) == len(set(ids)) == pack["official_case_count"] == pack["league_denominator"] == 20
    assert sorted({c["round"] for c in pack["cases"]}) == [1, 2]
    assert sum(c["round"] == 1 for c in pack["cases"]) == 10


def test_event_enums_cover_case_pack():
    pack = json.loads((ROOT / "assignment_03_bank_service_cases.json").read_text(encoding="utf-8"))
    props = EVENT.schema["properties"]
    assert {c["service_type"] for c in pack["cases"]} == set(props["service_type"]["enum"])
    assert {c["priority"] for c in pack["cases"]} <= set(props["priority"]["enum"])


# --- service events --------------------------------------------------------

def test_assignment_sample_event_is_valid():
    EVENT.validate(example("service_event.json"))


@pytest.mark.parametrize("field", ["event_id", "service_id", "team_id", "event_version", "occurred_at", "status"])
def test_event_missing_field_is_rejected(field):
    event = example("service_event.json")
    del event[field]
    assert not EVENT.is_valid(event)


@pytest.mark.parametrize("field,value", [
    ("schema_version", 2),
    ("event_version", 0),
    ("status", "done"),
    ("case_id", "CASE-21"),
    ("occurred_at", "2026-12-15 08:00:00"),       # not ISO-8601 UTC
    ("occurred_at", "2026-12-15T10:00:00+02:00"),  # must be normalised to Z
    ("event_type", "service_closed"),
])
def test_event_bad_values_are_rejected(field, value):
    event = example("service_event.json")
    event[field] = value
    assert not EVENT.is_valid(event)


def test_event_unknown_field_is_rejected():
    event = example("service_event.json")
    event["score"] = 100
    assert not EVENT.is_valid(event)


# --- evaluations -----------------------------------------------------------

def test_submitted_evaluation_is_valid():
    EVALUATION.validate(example("service_evaluation_submitted.json"))


def approval(action: str) -> dict:
    msg = example("service_evaluation_submitted.json")
    for key in ("q_levels", "d_levels", "customer_rating", "rating_source", "rationale"):
        msg.pop(key)
    msg.update(action=action, message_id="T01-EV0002", actor_id="ADMIN01", actor_role="competition_admin")
    return msg


def test_approval_without_content_is_valid():
    EVALUATION.validate(approval("approved"))


def test_approval_cannot_change_levels():
    msg = approval("approved")
    msg["customer_rating"] = 5
    assert not EVALUATION.is_valid(msg)


def test_revocation_requires_rationale():
    msg = approval("revoked")
    assert not EVALUATION.is_valid(msg)
    msg["rationale"] = "Explicit, documented revocation."
    EVALUATION.validate(msg)


def test_submission_needs_evaluator_role_and_full_content():
    msg = example("service_evaluation_submitted.json")
    bad_role = dict(msg, actor_role="competition_admin")
    assert not EVALUATION.is_valid(bad_role)
    no_rating = copy.deepcopy(msg)
    del no_rating["customer_rating"]
    assert not EVALUATION.is_valid(no_rating)


@pytest.mark.parametrize("rating", [0, 6, 3.5])
def test_customer_rating_range(rating):
    msg = example("service_evaluation_submitted.json")
    msg["customer_rating"] = rating
    assert not EVALUATION.is_valid(msg)


def test_evaluation_has_no_score_field():
    msg = example("service_evaluation_submitted.json")
    msg["service_score"] = 88.75
    assert not EVALUATION.is_valid(msg)


# --- team_service_results.jsonl ---------------------------------------------

def results_lines() -> list[dict]:
    text = (CONTRACTS / "examples" / "team_service_results.jsonl").read_text(encoding="utf-8")
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def test_results_example_lines_are_valid():
    lines = results_lines()
    assert lines[1]["service"] is None and lines[1]["evaluations"] == []
    for line in lines:
        RESULTS.validate(line)


def test_results_reject_ready_made_score_and_foreign_pack():
    line = results_lines()[0]
    assert not RESULTS.is_valid(dict(line, league_score=80))
    assert not RESULTS.is_valid(dict(line, case_pack_id="OTHER-PACK"))
    assert not RESULTS.is_valid(dict(line, submission_commit="abc123"))
