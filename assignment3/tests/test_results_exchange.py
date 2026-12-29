"""Export and import of team_service_results.jsonl, and the round 2 plan (offline)."""
from __future__ import annotations

import copy
import json
from decimal import Decimal

import pytest

from league import hierarchy, scoring_oracle as oracle
from league.demo_round import CORRECTED_SERVICE, WEAK, correction_messages, round_messages
from league.producer import validate
from league.results_exchange import (Central, build_lines, content_hash, evaluation_statuses, load_lines,
                                     messages_of, problems)
from league import config
from league.stage7_e2e import AFTER_CORRECTION, AFTER_ROUND_2, bad_files

SHA = "a" * 40
REGISTRY = {"mode": "demo", "teams": {"T01": {"submission_commit": SHA}, "T02": {"submission_commit": SHA}}}


def facts(team: str, corrected: bool = True) -> tuple[list, list, list]:
    """service_current / evaluation_versions / decisions rows, as Flink builds them from both rounds."""
    events, evals = [], []
    for n in (1, 2):
        m = round_messages(n)
        events, evals = events + m["events"], evals + m["evaluations"]
    if corrected:
        evals += list(correction_messages())
    services, versions, decisions = {}, [], []
    for e in (e for e in events if e["team_id"] == team):
        s = services.setdefault(e["service_id"], {
            **{k: e[k] for k in ("service_id", "case_id", "branch_id", "customer_id", "representative_id", "manager_id")},
            "opened_at": None, "first_response_at": None, "closure_event_id": None, "closure_version": None})
        s |= {"state_version": e["event_version"], "status": e["status"]}
        if e["event_type"] == "first_response":
            s["first_response_at"] = e["occurred_at"].replace("Z", "+00:00")
            s["opened_at"] = s["opened_at"] or "2026-12-15T08:00:00+00:00"  # the stage 2 sample event
        if e["event_type"] == "service_opened":
            s["opened_at"] = e["occurred_at"].replace("Z", "+00:00")
        if e["status"] == "closed":
            s |= {"closure_event_id": e["event_id"], "closure_version": e["event_version"]}
    for m in (m for m in evals if m["team_id"] == team):
        if m["action"] == "submitted":
            versions.append({**m, "submitted_by": m["actor_id"], **{f"q_{k}": v for k, v in m["q_levels"].items()},
                             **{f"d_{k}": v for k, v in m["d_levels"].items()}})
        else:
            decisions.append(m)
    return list(services.values()), versions, decisions


def export(team: str, corrected: bool = True, previous=None) -> list[dict]:
    return build_lines(team, SHA, *facts(team, corrected), {}, previous)


def reasons(lines, ledger=None, registry=REGISTRY) -> set[str]:
    return {p["reason"] for p in problems(lines, registry, ledger or {})}


def ledger_of(lines) -> dict:
    return {lines[0]["team_id"]: {x["case_id"]: {"line": x} for x in lines}}


def league_from_messages(corrected: bool) -> dict[str, Decimal]:
    """Score of the messages themselves, with the oracle: does the plan give the promised table?"""
    counted = []
    for team in ("T01", "T02"):
        for line in export(team, corrected):
            for e in (e for e in line["evaluations"] if e["status"] == "approved"):
                target = next(c for c in hierarchy.load_cases()["cases"] if c["case_id"] == line["case_id"])
                opened, reply = (messages_of(line)[0][i]["occurred_at"] for i in (0, 1))
                from datetime import datetime
                secs = int((datetime.fromisoformat(reply.replace("Z", "+00:00"))
                            - datetime.fromisoformat(opened.replace("Z", "+00:00"))).total_seconds())
                q, d = oracle.level_score(list(e["q_levels"].values())), oracle.level_score(list(e["d_levels"].values()))
                score = oracle.service_score(q, oracle.c_score(e["customer_rating"]),
                                             oracle.s_score(secs, target["first_response_target_minutes"]), d)
                counted.append({"team_id": team, "case_id": line["case_id"], "score": score, "q": q})
    return {r["team_id"]: Decimal(r["league_score"]) for r in oracle.league(["T01", "T02"], counted)}


# ------------------------------------------------------------------- round 2

def test_round_2_changes_the_leader_and_the_correction_changes_it_back():
    assert league_from_messages(corrected=False) == AFTER_ROUND_2
    assert league_from_messages(corrected=True) == AFTER_CORRECTION


def test_round_2_ids_are_new_and_valid():
    one, two = round_messages(1), round_messages(2)
    assert not {e["event_id"] for e in one["events"]} & {e["event_id"] for e in two["events"]}
    for m in two["evaluations"] + list(correction_messages()):
        validate(m, config.TOPIC_EVALUATIONS)
    for e in two["events"]:
        validate(e)


def test_correction_is_a_new_version_for_the_same_closure():
    draft, approval = correction_messages()
    v1 = [m for m in round_messages(2)["evaluations"] if m["service_id"] == CORRECTED_SERVICE]
    assert draft["evaluation_version"] == approval["evaluation_version"] == 2
    assert {draft["evaluated_closure_event_id"], approval["evaluated_closure_event_id"]} == {v1[0]["evaluated_closure_event_id"]}
    assert not {draft["message_id"], approval["message_id"]} & {m["message_id"] for m in v1}
    assert tuple(draft["q_levels"].values()) == WEAK.q


# -------------------------------------------------------------------- export

def test_export_has_20_lines_and_marks_the_unfinished_case():
    lines = export("T02")
    assert [x["case_id"] for x in lines] == [f"CASE-{n:02d}" for n in range(1, 21)]
    assert lines[19]["service"]["status"] == "in_progress" and lines[19]["evaluations"] == []
    assert [e["status"] for e in lines[11]["evaluations"]] == ["superseded", "approved"]


def test_untouched_case_is_null():
    services, versions, decisions = facts("T01")
    lines = build_lines("T01", SHA, services[1:], versions, decisions, {})
    assert lines[0]["service"] is None and lines[0]["evaluations"] == []


def test_result_version_grows_only_when_the_line_changes():
    first = export("T02", corrected=False)
    assert export("T02", corrected=False, previous=first) == first
    second = export("T02", corrected=True, previous=first)
    assert [x["case_id"] for x in second if x["result_version"] == 2] == ["CASE-12"]


@pytest.mark.parametrize("decisions,expected", [
    ([], ["draft", "draft"]),
    ([("approved", 1)], ["approved", "draft"]),
    ([("approved", 1), ("approved", 2)], ["superseded", "approved"]),
    ([("approved", 1), ("approved", 2), ("revoked", 2)], ["superseded", "revoked"]),
])
def test_evaluation_statuses(decisions, expected):
    rows = [{"action": a, "evaluation_version": v, "actor_id": "ADMIN01", "occurred_at": str(i)}
            for i, (a, v) in enumerate(decisions)]
    assert [s for s, _ in evaluation_statuses([1, 2], rows).values()] == expected


# -------------------------------------------------------------------- import

@pytest.mark.parametrize("team", ["T01", "T02"])
def test_good_file_is_accepted_and_its_messages_pass_every_check(team):
    lines = export(team)
    assert problems(lines, REGISTRY, {}) == []
    h, cases = hierarchy.load(), hierarchy.load_cases()
    ids = []
    for line in lines:
        events, evals = messages_of(line)
        for e in events:
            validate(e)
            assert hierarchy.check_ownership(e, h, cases) is None
        for m in evals:
            validate(m, config.TOPIC_EVALUATIONS)
            assert hierarchy.check_evaluation_actor(m, h, cases) is None
        ids += [x.get("event_id") or x["message_id"] for x in events + evals]
    assert len(ids) == len(set(ids))


@pytest.mark.parametrize("name", list(bad_files(export("T01"), export("T02"))))
def test_bad_file_is_refused(name):
    reason, lines = bad_files(export("T01"), export("T02"))[name]
    assert reason in reasons(lines)


def test_official_league_refuses_demo_data():
    assert "DEMO_DATA_IN_OFFICIAL_LEAGUE" in reasons(export("T01"), registry={**REGISTRY, "mode": "official"})


def test_draft_with_an_approver_is_refused():
    lines = export("T01")
    lines[0]["evaluations"][0]["status"] = "draft"
    assert "INCONSISTENT_EVALUATION_STATUS" in reasons(lines)


def test_versions_against_the_ledger():
    old, new = export("T02", corrected=False), None
    new = export("T02", corrected=True, previous=old)
    assert reasons(new, ledger_of(old)) == set()
    assert "STALE_RESULT_VERSION" in reasons(old, ledger_of(new))
    rewritten = copy.deepcopy(old)
    rewritten[3]["evaluations"][0]["customer_rating"] = 1
    assert "RESULT_VERSION_REWRITTEN" in reasons(rewritten, ledger_of(old))
    rewritten[3]["result_version"] = 2  # a new version number does not allow editing history
    assert reasons(rewritten, ledger_of(old)) == {"EVALUATION_HISTORY_REWRITTEN"}


def test_reimport_sends_nothing_and_resend_sends_the_same_ids(tmp_path):
    sent = []

    def send(messages, topic=config.TOPIC_EVENTS):
        sent.append([m.get("event_id") or m["message_id"] for m in messages])

    desk = Central(tmp_path)
    desk.register("T02", SHA)
    lines = export("T02")
    first = desk.import_lines(lines, send=send)
    assert first["accepted"] and first["changed_lines"] == 20
    assert desk.import_lines(lines, send=send)["messages_sent"] == 0 and len(sent) == 2
    assert desk.import_lines(lines, resend=True, send=send)["messages_sent"] == first["messages_sent"]
    assert sent[:2] == sent[2:]


def test_failed_send_is_not_recorded_as_imported(tmp_path):
    def broken(*_args, **_kwargs):
        raise RuntimeError("Kafka did not confirm")

    desk = Central(tmp_path)
    desk.register("T01", SHA)
    with pytest.raises(RuntimeError):
        desk.import_lines(export("T01"), send=broken)
    assert not (tmp_path / "ledger.json").exists()


def test_rejection_is_documented(tmp_path):
    desk = Central(tmp_path)
    lines = export("T01")
    assert not desk.import_lines(lines)["accepted"]
    entry = json.loads((tmp_path / "rejections.jsonl").read_text())
    assert entry["claimed_team"] == ["T01"] and entry["content_sha256"] == content_hash(lines)
    assert entry["problems"][0]["reason"] == "TEAM_NOT_REGISTERED"
    (tmp_path / "broken.jsonl").write_text("{not json\n")
    assert desk.import_file(tmp_path / "broken.jsonl")["problems"][0]["reason"] == "INVALID_JSON"


def test_first_response_that_arrives_later_gets_its_own_event_id():
    line = export("T02")[19]
    early = copy.deepcopy(line)
    early["service"] |= {"first_response_at": None, "state_version": 2, "status": "in_progress"}
    a, b = ({e["event_id"]: e for e in messages_of(x)[0]} for x in (early, line))
    assert all(a[i] == b[i] for i in a.keys() & b.keys())


def test_example_file_is_a_full_valid_submission():
    lines = load_lines(config.ROOT / "contracts" / "examples" / "team_service_results.jsonl")
    registry = {"mode": "demo", "teams": {"T01": {"submission_commit": lines[0]["submission_commit"]}}}
    assert problems(lines, registry, {}) == []
    assert {e["status"] for x in lines for e in x["evaluations"]} == {"draft", "approved", "superseded", "revoked"}
