"""Offline tests: evaluator rules, evaluation contract, generated Flink SQL."""
import copy
import json

import pytest

from league import config, hierarchy
from league.curated import JOBS, render_sql
from league.pipeline import sql_statements
from league.producer import InvalidEvent, validate

H = hierarchy.load()
CASES = hierarchy.load_cases()
EXAMPLE = json.loads((config.ROOT / "contracts" / "examples" / "service_evaluation_submitted.json")
                     .read_text(encoding="utf-8"))


def test_example_evaluation_passes_contract_and_actor_rules():
    validate(EXAMPLE, config.TOPIC_EVALUATIONS)
    assert hierarchy.check_evaluation_actor(EXAMPLE, H, CASES) is None


@pytest.mark.parametrize("change, reason", [
    ({"actor_id": "R101A"}, "REPRESENTATIVE_CANNOT_EVALUATE"),          # no self-evaluation by a representative
    ({"actor_id": "EVAL99"}, "UNAUTHORIZED_ACTOR"),
    ({"actor_id": "EVAL02", "team_id": "T02"}, "UNAUTHORIZED_ACTOR"),  # EVAL02 covers T01 only
    ({"actor_role": "competition_admin"}, "UNAUTHORIZED_ACTOR"),        # EVAL01 is not an admin
    ({"data_origin": "official"}, "OFFICIAL_NOT_AUTHORIZED"),          # no official evaluators locally
    ({"actor_id": "ADMIN01", "actor_role": "competition_admin"}, None),
])
def test_evaluation_actor_rules(change, reason):
    assert hierarchy.check_evaluation_actor({**EXAMPLE, **change}, H, CASES) == reason


def test_contract_refuses_score_field_and_bad_rating():
    with pytest.raises(InvalidEvent):
        validate({**EXAMPLE, "score": 100}, config.TOPIC_EVALUATIONS)  # a ready score is never accepted
    with pytest.raises(InvalidEvent):
        validate({**EXAMPLE, "customer_rating": 7}, config.TOPIC_EVALUATIONS)


def test_event_contract_still_used_for_events_topic():
    with pytest.raises(InvalidEvent):
        validate(EXAMPLE)  # an evaluation is not a valid service event


@pytest.mark.parametrize("mutate, message", [
    (lambda h: h["evaluators"].append({**h["evaluators"][0], "evaluator_id": "EVAL01"}), "duplicate evaluator_id"),
    (lambda h: h["evaluators"][0].__setitem__("role", "representative"), "unknown role"),
    (lambda h: h["evaluators"][0].__setitem__("teams", ["T55"]), "unknown or empty teams"),
    (lambda h: h["evaluators"][0].__setitem__("official", "no"), "official must be"),
])
def test_invalid_evaluators_are_detected(mutate, message):
    h = copy.deepcopy(H)
    mutate(h)
    assert any(message in e for e in hierarchy.validate(h))


def test_demo_evaluators_are_not_official():
    assert all(e["official"] is False for e in H["evaluators"])
    assert hierarchy.ownership_keys(H, CASES)["OFFICIAL_KEYS"] == "||"


def test_dim_evaluators_one_row_per_team():
    rows = hierarchy.dimension_rows(H, CASES)["dim_evaluators"]
    assert len(rows) == sum(len(e["teams"]) for e in H["evaluators"])


def test_evaluations_sql_rendered_and_keyed():
    text = render_sql("evaluations")
    statements = sql_statements(text=text)
    assert "${" not in "\n".join(statements) and statements[-1].startswith("EXECUTE STATEMENT SET")
    for table, key in [("evaluation_history", "PRIMARY KEY (message_id)"),
                       ("evaluation_versions", "PRIMARY KEY (evaluation_id, evaluation_version)"),
                       ("evaluation_current", "PRIMARY KEY (service_id)"),
                       ("evaluations_rejected", "PRIMARY KEY (kafka_partition, kafka_offset)"),
                       ("evaluation_message_quality", "PRIMARY KEY (message_id)")]:
        ddl = text[text.index(f"lake.bank_service.{table} ("):]
        ddl = ddl[:ddl.index("\n;\n")]
        assert key in ddl and "'write.upsert.enabled' = 'true'" in ddl, table
    assert set(JOBS["evaluations"].tables) == {"evaluation_history", "evaluation_versions", "evaluation_current",
                                               "evaluations_rejected", "evaluation_message_quality"}


def test_no_score_computed_in_flink():
    # Q/C/S/D and the score live only in the Cube model (section 9).
    text = render_sql("evaluations").lower()
    for word in ("0.40", "0.25", "service_score", "* 100"):
        assert word not in text


def test_both_jobs_tag_rejects_with_source_topic():
    for job, topic in [("events", "'bank.service.events'"), ("evaluations", "'bank.service.evaluations'")]:
        text = render_sql(job)
        assert "source_topic" in text and topic in text.split("EXECUTE STATEMENT SET")[1], job
