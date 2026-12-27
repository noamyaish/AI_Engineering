"""Offline tests: hierarchy rules, ownership checks, generated Flink SQL."""
import copy
import json

import pytest

from league import config, hierarchy
from league.curated import render_sql
from league.dimensions import DIM_SCHEMAS, insert_sql
from league.pipeline import sql_statements

H = hierarchy.load()
CASES = hierarchy.load_cases()
EVENT = json.loads((config.ROOT / "contracts" / "examples" / "service_event.json").read_text(encoding="utf-8"))


def test_demo_hierarchy_is_valid():
    assert hierarchy.validate(H) == []


def test_section4_minimums_per_league_team():
    for team in (t["team_id"] for t in H["teams"] if t["league_member"]):
        branches = [b["branch_id"] for b in H["branches"] if b["team_id"] == team]
        managers = [m for m in H["managers"] if m["branch_id"] in branches]
        reps = [r for r in H["representatives"] if r["manager_id"] in {m["manager_id"] for m in managers}]
        customers = [c for c in H["customers"] if c["branch_id"] in branches]
        assert len(branches) >= 2 and len(managers) >= 2 and len(reps) >= 4 and len(customers) >= 4


@pytest.mark.parametrize("mutate, message", [
    (lambda h: h["managers"].append({"manager_id": "M109", "branch_id": "101", "manager_name": "x"}), "managers"),
    (lambda h: h["representatives"].pop(), "representatives"),
    (lambda h: h["customers"].__setitem__(0, {**h["customers"][0], "branch_id": "999"}), "unknown branch"),
    (lambda h: h["branches"].append(dict(h["branches"][0])), "duplicate branch_id"),
    (lambda h: h.__setitem__("synthetic_only", False), "synthetic_only"),
])
def test_invalid_hierarchy_is_detected(mutate, message):
    h = copy.deepcopy(H)
    mutate(h)
    errors = hierarchy.validate(h)
    assert any(message in e for e in errors), errors
    with pytest.raises(hierarchy.HierarchyError):
        hierarchy.require_valid(h)


def test_sample_event_passes_ownership():
    assert hierarchy.check_ownership(EVENT, H, CASES) is None


@pytest.mark.parametrize("change, reason", [
    ({"representative_id": "R202A"}, "REPRESENTATIVE_OWNERSHIP_MISMATCH"),   # acceptance test 4
    ({"customer_id": "C202A"}, "CUSTOMER_BRANCH_MISMATCH"),
    ({"manager_id": "M102"}, "MANAGER_BRANCH_MISMATCH"),
    ({"branch_id": "201"}, "BRANCH_TEAM_MISMATCH"),
    ({"team_id": "T55"}, "UNKNOWN_TEAM"),
    ({"service_type": "card_block"}, "CASE_ATTRIBUTE_MISMATCH"),
    ({"representative_id": "R101B"}, None),                                   # other rep of the same manager
])
def test_ownership_rules(change, reason):
    assert hierarchy.check_ownership({**EVENT, **change}, H, CASES) == reason


def test_case_assignments_one_instance_per_team_and_case():
    rows = hierarchy.case_assignments(H, CASES)
    league = [t["team_id"] for t in H["teams"] if t["league_member"]]
    assert len(rows) == 20 * len(league)
    assert len({(r["team_id"], r["case_id"]) for r in rows}) == len(rows)
    for r in rows:  # every assignment passes the same ownership rules as an event
        case = next(c for c in CASES["cases"] if c["case_id"] == r["case_id"])
        event = {**EVENT, **{k: r[k] for k in ("team_id", "case_id", "branch_id", "manager_id",
                                                "representative_id", "customer_id")},
                 "service_type": case["service_type"], "priority": case["priority"]}
        assert hierarchy.check_ownership(event, H, CASES) is None


def test_test_team_is_not_in_league():
    t99 = next(t for t in H["teams"] if t["team_id"] == "T99")
    assert t99["league_member"] is False
    assert all(r["team_id"] != "T99" for r in hierarchy.case_assignments(H, CASES))


def test_unsafe_key_is_refused():
    h = copy.deepcopy(H)
    h["teams"][0]["team_id"] = "T01'"
    with pytest.raises(hierarchy.HierarchyError):
        hierarchy.ownership_keys(h, CASES)


def test_curated_sql_has_all_placeholders_filled():
    statements = sql_statements(text=render_sql())
    assert "${" not in "\n".join(statements)
    assert statements[-1].startswith("EXECUTE STATEMENT SET")
    keys = hierarchy.ownership_keys(H, CASES)
    assert any(keys["REP_KEYS"] in s for s in statements)


def test_curated_sinks_are_keyed_upserts():
    text = render_sql()
    for table, key in [("service_events", "PRIMARY KEY (event_id)"), ("service_current", "PRIMARY KEY (service_id)"),
                       ("service_events_rejected", "PRIMARY KEY (kafka_partition, kafka_offset)"),
                       ("event_id_quality", "PRIMARY KEY (event_id)")]:
        ddl = text[text.index(f"lake.bank_service.{table} ("):]
        ddl = ddl[:ddl.index("\n;\n")]
        assert key in ddl and "'write.upsert.enabled' = 'true'" in ddl, table


def test_dimension_insert_escapes_quotes():
    rows = [{"team_id": "T01", "team_name": "O'Brien", "league_member": True, "is_demo": True}]
    sql = insert_sql("dim_teams", rows)
    assert "'O''Brien'" in sql and "TRUE" in sql


def test_dimension_rows_match_schemas():
    rows = hierarchy.dimension_rows(H, CASES)
    assert set(rows) == set(DIM_SCHEMAS)
    for table, table_rows in rows.items():
        insert_sql(table, table_rows)  # raises on a column mismatch
