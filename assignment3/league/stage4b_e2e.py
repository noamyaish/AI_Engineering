"""Stage 4b evidence: scores and league from Cube, acceptance tests 1, 2, 5-9.

First run:
  R1    publish demo round 1 (T01, T02)              -> test 7 + tie-break
  A1    resend a whole scored service                 -> league unchanged (test 1)
  A2    second service for (T02, CASE-01), perfect    -> not counted, league unchanged (test 2)
  A8    documentation_added on scored services        -> no double score (test 8)
  A5    T99-S9001 with evaluation v3 (stage 4a)       -> 88.75 (test 5)
  A6    replies at exactly T, 1.5T and 1.5T + 1 min   -> S = 100, 50, 0 (test 6)
  A9    draft, approve, revoke on T99-S9407           -> score kept / replaced / removed (test 9)
  AR    reopen + reclose T99-S9506                    -> not counted until a new approval
  then  every Cube score and the league are compared with scoring_oracle,
        a separately written calculation over the same source rows, and the
        league account gets the same league score through the SQL API.

A rerun (fixtures present) resends everything and must not change any score
or the league.

Usage: uv run python -m league.stage4b_e2e
Writes evidence/stage4b_scoring.json (or ..._rerun.json).
"""
from __future__ import annotations

import json
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import psycopg

from league import config, hierarchy, scoring_oracle as oracle
from league.config import Settings, load_settings
from league.cube_client import Cube, CubeError, issue_token
from league.curated import start_job
from league.demo_round import C, P, PERFECT, ONE_PARTIAL, publish_round, round_messages, ts
from league.producer import publish
from league.stage2_e2e import doris_rows
from league.stage3_e2e import wait_until

NS = f"{config.DORIS_CATALOG}.{config.LAKE_NAMESPACE}"
CASES = {c["case_id"]: c for c in hierarchy.load_cases()["cases"]}
OWNER99 = {"team_id": "T99", "branch_id": "991", "manager_id": "M991", "representative_id": "R991A",
           "customer_id": "C991A"}
SQ_DIMS = ["service_id", "team_id", "case_id", "status", "case_service_rank", "closure_event_id", "closure_version",
           "evaluation_id", "evaluation_version", "approval_state", "q_score", "c_score", "s_score", "d_score",
           "service_score", "final_case_score", "score_status", "response_minutes", "target_minutes"]
TL = ["team_id", "team_name", "league_rank", "league_score", "completion_rate", "approved_cases", "total_points",
      "q_total"]


# ----------------------------------------------------------------- messages

def ev(event_id: str, service_id: str, case_id: str, event_type: str, version: int, status: str, at: datetime,
       owner: dict = OWNER99) -> dict:
    case = CASES[case_id]
    return {"schema_version": 1, "event_id": event_id, "service_id": service_id, "case_id": case_id, **owner,
            "event_type": event_type, "event_version": version, "occurred_at": ts(at),
            "ingested_at": ts(at + timedelta(seconds=1)), "service_type": case["service_type"],
            "priority": case["priority"], "channel": "chat", "status": status}


def evaluation(message_id: str, action: str, evaluation_id: str, version: int, service_id: str, case_id: str,
               closure_version: int, closure_event_id: str, at: datetime, profile=None) -> dict:
    m = {"schema_version": 1, "message_id": message_id, "action": action, "evaluation_id": evaluation_id,
         "evaluation_version": version, "team_id": service_id[:3], "case_id": case_id, "service_id": service_id,
         "evaluated_service_version": closure_version, "evaluated_closure_event_id": closure_event_id,
         "actor_id": "EVAL01" if action == "submitted" else "ADMIN01",
         "actor_role": "evaluator" if action == "submitted" else "competition_admin",
         "data_origin": "demo", "occurred_at": ts(at)}
    if action == "revoked":
        m["rationale"] = "Stage 4b fixture: approval withdrawn"  # the contract requires a documented revocation
    if action == "submitted":
        m.update({"rationale": f"Stage 4b fixture ({profile.name})",
                  "q_levels": dict(zip(("request_identification", "solution_correctness", "handling_completeness",
                                        "explanation_clarity"), profile.q)),
                  "d_levels": dict(zip(("request_description", "actions_taken", "handling_outcome",
                                        "follow_up_or_closure"), profile.d)),
                  "customer_rating": profile.rating, "rating_source": "simulated_customer"})
    return m


def lifecycle(prefix: str, service_id: str, case_id: str, opened: datetime, reply_minutes: float,
              owner: dict = OWNER99) -> list[dict]:
    return [ev(f"{prefix}01", service_id, case_id, "service_opened", 1, "open", opened, owner),
            ev(f"{prefix}02", service_id, case_id, "first_response", 2, "in_progress",
               opened + timedelta(minutes=reply_minutes), owner),
            ev(f"{prefix}03", service_id, case_id, "status_changed", 3, "resolved", opened + timedelta(hours=3), owner),
            ev(f"{prefix}04", service_id, case_id, "status_changed", 4, "closed", opened + timedelta(hours=4), owner)]


DAY = datetime(2026, 12, 17, 8, 0, tzinfo=timezone.utc)
# A2: a second service for (T02, CASE-01), opened a day after T02-S0001.
T02_CASE01 = next(e for e in round_messages(1)["events"] if e["service_id"] == "T02-S0001" and e["event_version"] == 1)
A2_OWNER = {k: T02_CASE01[k] for k in ("team_id", "branch_id", "manager_id", "representative_id", "customer_id")}
A2_EVENTS = lifecycle("T02-E90", "T02-S0901", "CASE-01", DAY + timedelta(hours=1), 5, A2_OWNER)
A2_EVALS = [evaluation("T02-EV9001", "submitted", "T02-V0901", 1, "T02-S0901", "CASE-01", 4, "T02-E9004",
                       DAY + timedelta(hours=6), PERFECT),
            evaluation("T02-EV9002", "approved", "T02-V0901", 1, "T02-S0901", "CASE-01", 4, "T02-E9004",
                       DAY + timedelta(hours=7))]

# A8: documentation after the close (status stays closed, new version).
T02_S0001_CLOSE = next(e for e in round_messages(1)["events"] if e["event_id"] == "T02-E0104")
A8_EVENTS = [
    {**T02_S0001_CLOSE, "event_id": "T02-E0105", "event_type": "documentation_added", "event_version": 5,
     "occurred_at": "2026-12-18T09:00:00Z", "ingested_at": "2026-12-18T09:00:01Z"},
    ev("T99-E9006", "T99-S9001", "CASE-01", "documentation_added", 5, "closed",
       datetime(2026, 12, 15, 11, 0, tzinfo=timezone.utc)),
]

# A6: SLA boundaries on three T99 services (open + first response only).
A6 = []
for i, (case_id, factor, extra_s) in enumerate([("CASE-02", 1.0, 0), ("CASE-03", 1.5, 0), ("CASE-04", 1.5, 60)]):
    target = CASES[case_id]["first_response_target_minutes"]
    opened = DAY + timedelta(hours=2 + i)
    sid = f"T99-S93{i + 2:02d}"
    A6.append({"service_id": sid, "case_id": case_id, "target": target, "expected_s": [100, 50, 0][i],
               "events": [ev(f"T99-E93{i + 2:02d}1", sid, case_id, "service_opened", 1, "open", opened),
                          ev(f"T99-E93{i + 2:02d}2", sid, case_id, "first_response", 2, "in_progress",
                             opened + timedelta(minutes=target * factor, seconds=extra_s))]})

# A9: draft / approve / revoke on T99-S9407 (CASE-07).
A9_SID, A9_CASE = "T99-S9407", "CASE-07"
A9_TARGET = CASES[A9_CASE]["first_response_target_minutes"]
A9_EVENTS = lifecycle("T99-E97", A9_SID, A9_CASE, DAY + timedelta(hours=6), A9_TARGET / 2)
V2_8875 = type(PERFECT)("v2_88_75", (C, C, C, P), (C, C, C, C), 4, 0.5)   # Q=87.5, C=75, S=100, D=100


def a9(mid, action, version, hours, profile=None):
    return evaluation(mid, action, "T99-V9407", version, A9_SID, A9_CASE, 4, "T99-E9704",
                      DAY + timedelta(hours=hours), profile)


A9_STEPS = [
    ("submit_and_approve_v1", [a9("T99-EV9701", "submitted", 1, 12, PERFECT), a9("T99-EV9702", "approved", 1, 13)],
     "COUNTED", Decimal("100")),
    ("submit_v2_draft", [a9("T99-EV9703", "submitted", 2, 14, V2_8875)], "COUNTED", Decimal("100")),
    ("approve_v2", [a9("T99-EV9704", "approved", 2, 15)], "COUNTED", Decimal("88.75")),
    ("revoke_v2", [a9("T99-EV9705", "revoked", 2, 16)], "APPROVAL_REVOKED", None),
]

# AR: reopen and reclose T99-S9506 (CASE-06).
AR_SID, AR_CASE = "T99-S9506", "CASE-06"
AR_OPEN = DAY + timedelta(hours=8)
AR_EVENTS = lifecycle("T99-E95", AR_SID, AR_CASE, AR_OPEN, CASES[AR_CASE]["first_response_target_minutes"] / 2)


def ar(mid, action, version, closure_version, closure_event, hours, profile=None):
    return evaluation(mid, action, "T99-V9506", version, AR_SID, AR_CASE, closure_version, closure_event,
                      AR_OPEN + timedelta(hours=hours), profile)


AR_STEPS = [
    ("closed_and_approved", AR_EVENTS + [ar("T99-EV9501", "submitted", 1, 4, "T99-E9504", 5, ONE_PARTIAL),
                                         ar("T99-EV9502", "approved", 1, 4, "T99-E9504", 6)],
     "COUNTED", Decimal("95")),
    ("reopened", [ev("T99-E9505", AR_SID, AR_CASE, "service_reopened", 5, "open", AR_OPEN + timedelta(hours=7))],
     "REOPENED_NOT_CLOSED", None),
    ("closed_again", [ev("T99-E9506", AR_SID, AR_CASE, "status_changed", 6, "closed", AR_OPEN + timedelta(hours=8))],
     "EVALUATION_NOT_FOR_CURRENT_CLOSURE", None),
    ("new_approval_for_new_closure", [ar("T99-EV9503", "submitted", 2, 6, "T99-E9506", 9, PERFECT),
                                      ar("T99-EV9504", "approved", 2, 6, "T99-E9506", 10)],
     "COUNTED", Decimal("100")),
]


def send(messages: list[dict]) -> list[dict]:
    events = [m for m in messages if "event_id" in m]
    evals = [m for m in messages if "message_id" in m]
    out = publish(events) if events else []
    return out + (publish(evals, topic=config.TOPIC_EVALUATIONS) if evals else [])


# --------------------------------------------------------------------- cube

def dec(v) -> Decimal | None:
    return None if v is None else Decimal(str(v))


class League:
    def __init__(self, settings: Settings):
        self.cube = Cube(settings, issue_token(settings, "competition_admin", "stage4b_e2e"))

    def services(self, service_id: str | None = None) -> list[dict]:
        q = {"dimensions": [f"ServiceQuality.{d}" for d in SQ_DIMS], "order": {"ServiceQuality.service_id": "asc"}}
        if service_id:
            q["filters"] = [{"member": "ServiceQuality.service_id", "operator": "equals", "values": [service_id]}]
        return [{k.split(".")[1]: v for k, v in r.items()} for r in self.cube.load(q)]

    def service(self, service_id: str) -> dict | None:
        rows = self.services(service_id)
        return rows[0] if rows else None

    def table(self) -> list[dict]:
        q = {"dimensions": ["TeamLeague.team_id", "TeamLeague.team_name", "TeamLeague.league_rank"],
             "measures": [f"TeamLeague.{m}" for m in TL[3:]], "order": {"TeamLeague.league_rank": "asc"}}
        return [{k.split(".")[1]: v for k, v in r.items()} for r in self.cube.load(q)]

    def wait(self, fn, predicate, label: str, timeout: float = 180):
        start = time.monotonic()
        last = None
        while time.monotonic() - start < timeout:
            last = fn()
            if predicate(last):
                return last, round(time.monotonic() - start, 1)
            time.sleep(2)
        raise TimeoutError(f"{label}: last = {last}")


def team(table: list[dict], team_id: str) -> dict:
    return next(r for r in table if r["team_id"] == team_id)


# ------------------------------------------------------------------- oracle

def source_rows(settings: Settings) -> list[dict]:
    """Raw facts only (no formula): the oracle derives everything from these."""
    rows = doris_rows(settings, f"""SELECT s.service_id, s.team_id, s.case_id, s.is_closed, s.reopen_count,
        s.closure_event_id, s.closure_version, s.opened_at, s.first_response_at, k.first_response_target_minutes
          AS target_minutes, t.league_member, e.evaluation_id, e.evaluation_version, e.approval_state,
        e.case_id AS evaluation_case_id, e.approved_service_version, e.approved_closure_event_id,
        v.submitted_message_id AS version_submitted_id, v.evaluated_service_version, v.customer_rating,
        v.q_request_identification, v.q_solution_correctness, v.q_handling_completeness, v.q_explanation_clarity,
        v.d_request_description, v.d_actions_taken, v.d_handling_outcome, v.d_follow_up_or_closure
        FROM {NS}.service_current s JOIN {NS}.dim_cases k ON k.case_id = s.case_id
        JOIN {NS}.dim_teams t ON t.team_id = s.team_id
        LEFT JOIN {NS}.evaluation_current e ON e.service_id = s.service_id
        LEFT JOIN {NS}.evaluation_versions v ON v.evaluation_id = e.evaluation_id
          AND v.evaluation_version = e.evaluation_version""")

    def parse(v):
        if v is None:
            return None
        if isinstance(v, datetime):
            return v if v.tzinfo else v.replace(tzinfo=timezone.utc)
        return datetime.fromisoformat(str(v))

    groups: dict[tuple, list[dict]] = {}
    for r in rows:
        r["is_closed"] = str(r["is_closed"]).lower() in {"1", "true"}
        op, fr = parse(r["opened_at"]), parse(r["first_response_at"])
        r["response_seconds"] = int((fr - op).total_seconds()) if op and fr else None
        r["_open_key"] = (op or datetime.max.replace(tzinfo=timezone.utc), r["service_id"])
        groups.setdefault((r["team_id"], r["case_id"]), []).append(r)
    for g in groups.values():
        for i, r in enumerate(sorted(g, key=lambda x: x["_open_key"])):
            r["case_service_rank"] = i + 1
    return rows


def oracle_expectations(settings: Settings) -> tuple[dict, list[dict]]:
    expected, counted, league_teams = {}, [], set()
    for r in source_rows(settings):
        q = oracle.level_score([r["q_request_identification"], r["q_solution_correctness"],
                                r["q_handling_completeness"], r["q_explanation_clarity"]])
        d = oracle.level_score([r["d_request_description"], r["d_actions_taken"], r["d_handling_outcome"],
                                r["d_follow_up_or_closure"]])
        c = oracle.c_score(r["customer_rating"])
        s = oracle.s_score(r["response_seconds"], r["target_minutes"])
        score = oracle.service_score(q, c, s, d)
        status = oracle.score_status(r)
        expected[r["service_id"]] = {"q_score": q, "c_score": c, "s_score": None if s is None else Decimal(s),
                                     "d_score": d, "service_score": score, "score_status": status,
                                     "final_case_score": score if status == "COUNTED" else None}
        if str(r["league_member"]).lower() in {"1", "true"} and status == "COUNTED":
            counted.append({"team_id": r["team_id"], "case_id": r["case_id"], "score": score, "q": q})
    for t in hierarchy.load()["teams"]:
        if t["league_member"]:
            league_teams.add(t["team_id"])
    return expected, oracle.league(sorted(league_teams), counted)


def compare_with_oracle(settings: Settings, lg: League) -> dict:
    expected, expected_league = oracle_expectations(settings)
    services = {r["service_id"]: r for r in lg.services()}
    mismatches = []
    for sid, exp in expected.items():
        got = services.get(sid)
        if got is None:
            mismatches.append({"service_id": sid, "missing_in_cube": True})
            continue
        for k, v in exp.items():
            g = got[k] if k == "score_status" else dec(got[k])
            if g != v:
                mismatches.append({"service_id": sid, "field": k, "cube": str(got[k]), "oracle": str(v)})
    table = lg.table()
    league_mismatch = []
    for exp in expected_league:
        got = team(table, exp["team_id"])
        for k in ("league_score", "completion_rate", "approved_cases", "q_total", "league_rank"):
            if dec(got[k]) != Decimal(exp[k]):
                league_mismatch.append({"team_id": exp["team_id"], "field": k, "cube": got[k],
                                        "oracle": str(exp[k])})
    return {"services_compared": len(expected), "service_mismatches": mismatches,
            "league_oracle": [{k: str(v) for k, v in r.items()} for r in expected_league],
            "league_mismatches": league_mismatch}


def league_via_sql_api(settings: Settings) -> list[dict]:
    params = dict(host="127.0.0.1", port=settings.cube_sql_port, dbname="cube", connect_timeout=10,
                  user=settings.cube_sql_league_user, password=settings.cube_sql_league_password)
    with psycopg.connect(**params) as conn:
        rows = conn.execute("SELECT team_id, MEASURE(league_score) AS league_score, "
                            "MEASURE(completion_rate) AS completion_rate FROM TeamLeague GROUP BY 1 ORDER BY 1"
                            ).fetchall()
    return [{"team_id": r[0], "league_score": str(r[1]), "completion_rate": str(r[2])} for r in rows]


# --------------------------------------------------------------------- main

def all_messages() -> list[dict]:
    r1 = round_messages(1)
    msgs = r1["events"] + r1["evaluations"] + A2_EVENTS + A2_EVALS + A8_EVENTS
    for item in A6:
        msgs += item["events"]
    msgs += A9_EVENTS
    for _, step, *_ in A9_STEPS:
        msgs += step
    for _, step, *_ in AR_STEPS:
        msgs += step
    return msgs


def snapshot(lg: League) -> dict:
    return {"services": lg.services(), "league": lg.table()}


def first_run(settings: Settings, lg: League, report: dict, checks: dict) -> None:
    refresh = {}

    # R1 - demo round 1
    report["round_1"] = publish_round(1)
    table, secs = lg.wait(lg.table, lambda t: all(int(r["approved_cases"]) == 10 for r in t), "round 1 league")
    refresh["round_1_publish_to_cube"] = secs
    report["league_after_round_1"] = table
    t01, t02 = team(table, "T01"), team(table, "T02")
    checks["test7_T02_47_5_and_50pct"] = dec(t02["league_score"]) == Decimal("47.5") and dec(t02["completion_rate"]) == Decimal("0.5")
    checks["tie_broken_by_q_total"] = (dec(t01["league_score"]) == dec(t02["league_score"])
                                       and t01["approved_cases"] == t02["approved_cases"]
                                       and dec(t01["q_total"]) > dec(t02["q_total"])
                                       and t01["league_rank"] == "1" and t02["league_rank"] == "2")
    base = lg.table()

    # A1 - resend a whole scored service (all four events of T02-S0001)
    resend = [e for e in round_messages(1)["events"] if e["service_id"] == "T02-S0001"]
    report["A1_resend"] = {"sent": send(resend)}
    wait_until(settings, f"SELECT copies FROM {NS}.event_id_quality WHERE event_id = 'T02-E0104'", (),
               lambda r: r and r[0]["copies"] >= 2)
    time.sleep(12)
    report["A1_resend"]["league_after"] = lg.table()
    checks["test1_resend_league_unchanged"] = report["A1_resend"]["league_after"] == base

    # A2 - second service for the same (team, case)
    send(A2_EVENTS + A2_EVALS)
    row, secs = lg.wait(lambda: lg.service("T02-S0901"), lambda r: r and r["evaluation_id"] == "T02-V0901", "A2")
    report["A2_second_service"] = {"service": row, "league_after": lg.table()}
    checks["test2_second_service_not_counted"] = (row["score_status"] == "NOT_FIRST_SERVICE_FOR_CASE"
                                                 and dec(row["service_score"]) == Decimal("100")
                                                 and report["A2_second_service"]["league_after"] == base)

    # A8 - documentation after scoring
    before99 = lg.service("T99-S9001")
    send(A8_EVENTS)
    wait_until(settings, f"SELECT event_count FROM {NS}.service_current WHERE service_id = 'T99-S9001'", (),
               lambda r: r and r[0]["event_count"] >= 6)
    wait_until(settings, f"SELECT event_count FROM {NS}.service_current WHERE service_id = 'T02-S0001'", (),
               lambda r: r and r[0]["event_count"] >= 5)
    time.sleep(12)
    after99 = lg.service("T99-S9001")
    events_t02 = lg.cube.load({"measures": ["ServiceEvents.event_count"], "filters": [
        {"member": "ServiceEvents.service_id", "operator": "equals", "values": ["T02-S0001"]}]})
    report["A8_documentation"] = {"T99-S9001_before": before99, "T99-S9001_after": after99,
                                  "T02-S0001_events_in_cube": events_t02, "league_after": lg.table()}
    checks["test8_no_double_score"] = (before99["final_case_score"] == after99["final_case_score"]
                                       and after99["closure_event_id"] == "T99-E9004"
                                       and report["A8_documentation"]["league_after"] == base)

    # A5 - section 7 example
    s = lg.service("T99-S9001")
    report["A5_score_example"] = s
    checks["test5_88_75"] = (dec(s["q_score"]) == Decimal("87.5") and dec(s["c_score"]) == Decimal("75")
                             and dec(s["s_score"]) == 100 and dec(s["d_score"]) == 100
                             and dec(s["final_case_score"]) == Decimal("88.75"))

    # A6 - SLA boundaries
    for item in A6:
        send(item["events"])
    got = []
    for item in A6:
        row, _ = lg.wait(lambda sid=item["service_id"]: lg.service(sid), lambda r: r and r["s_score"] is not None,
                         item["service_id"])
        got.append({"service_id": item["service_id"], "target_minutes": item["target"],
                    "response_minutes": row["response_minutes"], "s_score": row["s_score"],
                    "expected": item["expected_s"]})
    report["A6_sla_boundaries"] = got
    checks["test6_sla_100_50_0"] = all(dec(g["s_score"]) == g["expected"] for g in got)

    # A9 - draft / approve / revoke
    send(A9_EVENTS)
    lg.wait(lambda: lg.service(A9_SID), lambda r: r and r["status"] == "closed", "A9 closed")
    steps = []
    for name, msgs, status, score in A9_STEPS:
        sent_at = time.monotonic()
        send(msgs)
        if name == "submit_v2_draft":
            wait_until(settings, f"SELECT 1 FROM {NS}.evaluation_versions WHERE evaluation_id = 'T99-V9407' "
                                 "AND evaluation_version = 2", (), bool)
            time.sleep(12)
            row = lg.service(A9_SID)
        else:
            row, _ = lg.wait(lambda: lg.service(A9_SID),
                             lambda r, st=status, sc=score: r and r["score_status"] == st and dec(r["final_case_score"]) == sc,
                             f"A9 {name}")
        refresh[f"A9_{name}"] = round(time.monotonic() - sent_at, 1)
        steps.append({"step": name, "expected_status": status, "expected_final": str(score),
                      "score_status": row["score_status"], "final_case_score": row["final_case_score"],
                      "evaluation_version": row["evaluation_version"], "approval_state": row["approval_state"]})
    report["A9_draft_approve_revoke"] = steps
    checks["test9_draft_approve_revoke"] = all(s["score_status"] == s["expected_status"]
                                               and dec(s["final_case_score"]) == dec(None if s["expected_final"] == "None" else s["expected_final"])
                                               for s in steps)

    # AR - reopen
    steps = []
    for name, msgs, status, score in AR_STEPS:
        send(msgs)
        row, _ = lg.wait(lambda: lg.service(AR_SID),
                         lambda r, st=status, sc=score: r and r["score_status"] == st and dec(r["final_case_score"]) == sc,
                         f"AR {name}")
        steps.append({"step": name, "score_status": row["score_status"], "final_case_score": row["final_case_score"],
                      "closure_event_id": row["closure_event_id"], "evaluation_version": row["evaluation_version"]})
    report["AR_reopen"] = steps
    checks["reopen_needs_new_approval"] = [s["score_status"] for s in steps] == [s[2] for s in AR_STEPS]
    report["refresh_seconds"] = refresh


def main() -> int:
    settings = load_settings()
    report: dict = {"step": "stage4b_scoring", "started_at": datetime.now(timezone.utc).isoformat()}
    report["pipelines"] = {j: start_job(settings, j)["job_id"] for j in ("events", "evaluations")}
    lg = League(settings)
    checks: dict[str, bool] = {}

    # The LAST message of the first run marks it complete (an interrupted run is not a rerun).
    already = doris_rows(settings, f"SELECT 1 FROM {NS}.evaluation_history WHERE message_id = 'T99-EV9504'")
    report["mode"] = "rerun_same_ids" if already else "first_run"
    if already:
        before = snapshot(lg)
        report["rerun_sent"] = len(send(all_messages()))
        wait_until(settings, f"SELECT copies FROM {NS}.evaluation_message_quality WHERE message_id = 'T99-EV9504'",
                   (), lambda r: r and r[0]["copies"] >= 2)
        time.sleep(25)  # one more checkpoint + Cube refresh
        after = snapshot(lg)
        report["rerun"] = {"league_before": before["league"], "league_after": after["league"]}
        checks["rerun_changes_no_score"] = before == after
    else:
        first_run(settings, lg, report, checks)

    report["final_league"] = lg.table()
    report["service_quality"] = lg.services()
    report["representative_league"] = lg.cube.load({
        "dimensions": ["RepresentativeLeague.team_id", "RepresentativeLeague.representative_id",
                       "RepresentativeLeague.rank_in_team", "RepresentativeLeague.assigned_cases"],
        "measures": ["RepresentativeLeague.services", "RepresentativeLeague.approved_cases",
                     "RepresentativeLeague.total_points", "RepresentativeLeague.avg_score",
                     "RepresentativeLeague.completion_rate", "RepresentativeLeague.on_time_rate"],
        "filters": [{"member": "RepresentativeLeague.team_id", "operator": "equals",
                     "values": [t["team_id"] for t in hierarchy.load()["teams"] if t["league_member"]]}],
        "order": {"RepresentativeLeague.team_id": "asc", "RepresentativeLeague.rank_in_team": "asc"}})
    rep_points = {}
    for r in report["representative_league"]:
        rep_points[r["RepresentativeLeague.team_id"]] = rep_points.get(r["RepresentativeLeague.team_id"], Decimal(0)) \
            + dec(r["RepresentativeLeague.total_points"])
    checks["representative_points_add_up_to_team"] = all(
        rep_points.get(t["team_id"], Decimal(0)) == dec(t["total_points"]) for t in report["final_league"])

    report["oracle"] = compare_with_oracle(settings, lg)
    checks["cube_matches_oracle_services"] = not report["oracle"]["service_mismatches"]
    checks["cube_matches_oracle_league"] = not report["oracle"]["league_mismatches"]

    sql = league_via_sql_api(settings)
    rest = {r["team_id"]: r for r in report["final_league"]}
    report["league_sql_api_as_league_viewer"] = sql
    checks["sql_api_same_league_score_as_rest"] = all(
        dec(r["league_score"]) == dec(rest[r["team_id"]]["league_score"]) for r in sql) and len(sql) == len(rest)
    viewer = Cube(settings, issue_token(settings, "league_viewer", "stage4b_viewer"))
    try:
        viewer.load({"measures": ["ServiceQuality.service_count"]})
        denied = False
    except CubeError:
        denied = True
    report["league_viewer"] = {"meta_views": [c["name"] for c in viewer.meta()["cubes"]],
                               "service_quality_denied": denied}
    checks["league_viewer_only_team_league"] = denied and report["league_viewer"]["meta_views"] == ["TeamLeague"]

    report["checks"] = checks
    report["all_ok"] = all(checks.values())
    report["finished_at"] = datetime.now(timezone.utc).isoformat()
    out = config.EVIDENCE_DIR / ("stage4b_scoring_rerun.json" if already else "stage4b_scoring.json")
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps(checks, indent=2))
    print(f"\nall_ok={report['all_ok']}  ->  {out.relative_to(config.ROOT)}")
    return 0 if report["all_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
