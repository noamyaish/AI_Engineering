"""Stage 4a evidence: evaluation stream - versions, approval, revocation, authority.

All scenarios run on test team T99 (league_member = false), on service
T99-S9001 (closed at version 4 by event T99-E9004 in stage 3a).

First run, step by step (each step waits until Doris shows the result):
  E1 submit v1                     -> version stored, no active evaluation yet
  E2 approve v1                    -> v1 active
  E3 submit v2 (correction draft)  -> v1 still active (a draft changes nothing)
  E4 approve v2                    -> v2 active, v1 superseded
  E5 revoke v2                     -> NO active evaluation; no return to v1
  E6 resend E2 (same message_id)   -> nothing changes; flagged as a copy
  E7 another submission for v2     -> v2 content unchanged (first submission wins)
  E8 submit + approve v3           -> v3 active (a new version after a revoke)
     v3 = the section 7 example: Q=87.5, rating 4, D complete (score in 4b)
  R1-R6 actor / content rules      -> rejected with a reason, also on Kafka

A rerun (ids already present) resends everything at once and must leave
evaluation_current and evaluation_versions unchanged.

Usage: uv run python -m league.stage4a_e2e
Writes evidence/stage4a_evaluations.json (or ..._rerun.json).
"""
from __future__ import annotations

import json
import time
from datetime import datetime, timezone

import requests

from league import config
from league.config import Settings, load_settings
from league.curated import JOBS, start_job
from league.producer import publish
from league.stage2_e2e import doris_rows
from league.stage3_e2e import wait_until

NS = f"{config.DORIS_CATALOG}.{config.LAKE_NAMESPACE}"
SERVICE = {"team_id": "T99", "case_id": "CASE-01", "service_id": "T99-S9001",
           "evaluated_service_version": 4, "evaluated_closure_event_id": "T99-E9004"}

C, P, M = "complete", "partial", "missing"


def levels(q: tuple, d: tuple, rating: int) -> dict:
    return {
        "q_levels": dict(zip(("request_identification", "solution_correctness", "handling_completeness",
                              "explanation_clarity"), q)),
        "d_levels": dict(zip(("request_description", "actions_taken", "handling_outcome",
                              "follow_up_or_closure"), d)),
        "customer_rating": rating, "rating_source": "simulated_customer",
    }


def msg(message_id: str, action: str, version: int, actor: str, role: str, minute: int, **extra) -> dict:
    m = {"schema_version": 1, "message_id": message_id, "action": action, "evaluation_id": "T99-V9001",
         "evaluation_version": version, **SERVICE, "actor_id": actor, "actor_role": role, "data_origin": "demo",
         "occurred_at": f"2026-12-15T12:{minute:02d}:00Z"}
    m.update(extra)
    return m


V1 = levels((C, C, C, C), (C, C, C, C), 3)
V2 = levels((C, P, C, C), (C, C, P, C), 5)
V3 = levels((C, C, C, P), (C, C, C, C), 4)   # Q=87.5, C=75, D=100 -> 88.75 with S=100 (section 7)

E1 = msg("T99-EV9001", "submitted", 1, "EVAL01", "evaluator", 0, rationale="Demo v1", **V1)
E2 = msg("T99-EV9002", "approved", 1, "ADMIN01", "competition_admin", 5)
E3 = msg("T99-EV9003", "submitted", 2, "EVAL01", "evaluator", 10, rationale="Demo correction draft v2", **V2)
E4 = msg("T99-EV9004", "approved", 2, "ADMIN01", "competition_admin", 15)
E5 = msg("T99-EV9005", "revoked", 2, "ADMIN01", "competition_admin", 20, rationale="Demo: approval withdrawn")
E7 = msg("T99-EV9006", "submitted", 2, "EVAL01", "evaluator", 22, rationale="Second submission for v2",
         **levels((M, M, M, M), (M, M, M, M), 1))
E8a = msg("T99-EV9007", "submitted", 3, "EVAL01", "evaluator", 25, rationale="Demo v3 (section 7 example)", **V3)
E8b = msg("T99-EV9008", "approved", 3, "ADMIN01", "competition_admin", 30)

REJECTS = [
    ("REPRESENTATIVE_CANNOT_EVALUATE",
     msg("T99-EV9101", "submitted", 9, "R991A", "evaluator", 40, **V1)),
    ("UNAUTHORIZED_ACTOR",   # EVAL02 is authorised for T01 only
     msg("T99-EV9102", "approved", 3, "EVAL02", "evaluator", 41)),
    ("UNAUTHORIZED_ACTOR",   # EVAL01 is an evaluator, not a competition admin
     msg("T99-EV9103", "approved", 3, "EVAL01", "competition_admin", 42)),
    ("OFFICIAL_NOT_AUTHORIZED",
     msg("T99-EV9104", "submitted", 9, "EVAL01", "evaluator", 43, **V1, data_origin="official")),
    ("MISSING_LEVELS",
     msg("T99-EV9105", "submitted", 9, "EVAL01", "evaluator", 44, customer_rating=4,
         rating_source="simulated_customer")),
    ("INVALID_RATING",       # outside the contract; sent with validation off
     msg("T99-EV9106", "submitted", 9, "EVAL01", "evaluator", 45, **{**V1, "customer_rating": 7})),
]


def current(settings: Settings) -> dict | None:
    rows = doris_rows(settings, f"SELECT * FROM {NS}.evaluation_current WHERE service_id = %s", (SERVICE["service_id"],))
    return {k: (str(v) if v is not None else None) for k, v in rows[0].items()} if rows else None


def versions(settings: Settings) -> list[dict]:
    rows = doris_rows(settings, f"""SELECT evaluation_version, submitted_message_id, submitted_by, customer_rating,
        q_request_identification, q_solution_correctness, q_handling_completeness, q_explanation_clarity,
        d_request_description, d_actions_taken, d_handling_outcome, d_follow_up_or_closure
        FROM {NS}.evaluation_versions WHERE evaluation_id = 'T99-V9001' ORDER BY evaluation_version""")
    return [{k: (str(v) if v is not None else None) for k, v in r.items()} for r in rows]


def wait_current(settings: Settings, predicate, label: str) -> tuple[dict, float]:
    start = time.monotonic()
    while time.monotonic() - start < 120:
        row = current(settings)
        if predicate(row):
            return row, round(time.monotonic() - start, 1)
        time.sleep(2)
    raise TimeoutError(f"{label}: evaluation_current = {current(settings)}")


def summary(row: dict | None) -> dict | None:
    if row is None:
        return None
    return {k: row[k] for k in ("evaluation_version", "approval_state", "is_active", "approved_by",
                                "revoked_by", "approved_versions")}


def step(report: dict, name: str, messages: list[dict], settings: Settings, predicate) -> dict:
    sent = publish(messages, topic=config.TOPIC_EVALUATIONS)
    row, secs = wait_current(settings, predicate, name)
    report["steps"][name] = {"sent": [m["message_id"] for m in messages], "kafka": sent,
                             "seconds_until_visible": secs, "evaluation_current": summary(row)}
    return row


def is_true(value) -> bool:
    return str(value).lower() in {"1", "true"}


def first_run(settings: Settings, report: dict, checks: dict) -> None:
    report["steps"] = {}
    sent = publish([E1], topic=config.TOPIC_EVALUATIONS)
    rows, secs = wait_until(settings, f"SELECT evaluation_version FROM {NS}.evaluation_versions "
                                      "WHERE evaluation_id = 'T99-V9001'", (), lambda r: len(r) == 1)
    report["steps"]["E1_submit_v1"] = {"sent": ["T99-EV9001"], "kafka": sent, "seconds_until_visible": secs,
                                       "evaluation_current": summary(current(settings))}
    checks["E1_draft_not_active"] = current(settings) is None

    row = step(report, "E2_approve_v1", [E2], settings, lambda r: r and r["evaluation_version"] == "1")
    checks["E2_v1_active"] = row["approval_state"] == "approved" and is_true(row["is_active"])

    # A draft gives no signal in evaluation_current, so wait for its version row.
    sent = publish([E3], topic=config.TOPIC_EVALUATIONS)
    wait_until(settings, f"SELECT evaluation_version FROM {NS}.evaluation_versions WHERE evaluation_id = "
                         "'T99-V9001' AND evaluation_version = 2", (), bool)
    row = current(settings)
    report["steps"]["E3_submit_v2_draft"] = {"sent": ["T99-EV9003"], "kafka": sent, "evaluation_current": summary(row)}
    checks["E3_draft_keeps_v1"] = row["evaluation_version"] == "1" and is_true(row["is_active"])

    row = step(report, "E4_approve_v2", [E4], settings, lambda r: r and r["evaluation_version"] == "2")
    checks["E4_v2_supersedes_v1"] = (is_true(row["is_active"]) and row["approved_versions"] == "2")

    row = step(report, "E5_revoke_v2", [E5], settings, lambda r: r and r["approval_state"] == "revoked")
    checks["E5_revoke_leaves_no_active"] = (not is_true(row["is_active"]) and row["evaluation_version"] == "2")

    before = current(settings)
    sent = publish([E2], topic=config.TOPIC_EVALUATIONS)
    wait_until(settings, f"SELECT copies FROM {NS}.evaluation_message_quality WHERE message_id = 'T99-EV9002'",
               (), lambda r: r and r[0]["copies"] >= 2)
    after = current(settings)
    report["steps"]["E6_resend_approve_v1"] = {"kafka": sent, "before": summary(before), "after": summary(after)}
    checks["E6_resend_changes_nothing"] = before == after

    v2_before = [v for v in versions(settings) if v["evaluation_version"] == "2"]
    sent = publish([E7], topic=config.TOPIC_EVALUATIONS)
    wait_until(settings, f"SELECT message_id FROM {NS}.evaluation_history WHERE message_id = 'T99-EV9006'", (), bool)
    time.sleep(12)  # one more checkpoint, so a (wrong) overwrite of v2 would be visible
    v2_after = [v for v in versions(settings) if v["evaluation_version"] == "2"]
    report["steps"]["E7_second_submission_v2"] = {"kafka": sent, "v2_before": v2_before, "v2_after": v2_after}
    checks["E7_version_content_immutable"] = v2_before == v2_after and v2_after[0]["submitted_message_id"] == "T99-EV9003"

    row = step(report, "E8_submit_and_approve_v3", [E8a, E8b], settings,
               lambda r: r and r["evaluation_version"] == "3")
    checks["E8_new_version_active_after_revoke"] = (is_true(row["is_active"]) and row["approval_state"] == "approved"
                                                    and row["approved_versions"] == "3")


def rerun(settings: Settings, report: dict, checks: dict) -> None:
    before = {"current": current(settings), "versions": versions(settings)}
    copies_before = doris_rows(settings, f"SELECT copies FROM {NS}.evaluation_message_quality "
                                         "WHERE message_id = 'T99-EV9008'")
    n = copies_before[0]["copies"] if copies_before else 1
    sent = publish([E1, E2, E3, E4, E5, E7, E8a, E8b], topic=config.TOPIC_EVALUATIONS)
    _, secs = wait_until(settings, f"SELECT copies FROM {NS}.evaluation_message_quality WHERE message_id = 'T99-EV9008'",
                         (), lambda r: r and r[0]["copies"] > n)
    after = {"current": current(settings), "versions": versions(settings)}
    report["rerun"] = {"kafka": sent, "seconds_until_processed": secs, "before": before, "after": after}
    checks["rerun_changes_nothing"] = before == after


def main() -> int:
    settings = load_settings()
    report: dict = {"step": "stage4a_evaluations", "started_at": datetime.now(timezone.utc).isoformat(),
                    "test_team": "T99 (league_member = false)", "service": SERVICE}
    report["pipeline"] = start_job(settings, "evaluations")
    checks: dict[str, bool] = {}

    already = doris_rows(settings, f"SELECT message_id FROM {NS}.evaluation_history WHERE message_id = 'T99-EV9001'")
    report["mode"] = "rerun_same_message_ids" if already else "first_run"
    (rerun if already else first_run)(settings, report, checks)
    report["final_state"] = {"evaluation_current": current(settings), "evaluation_versions": versions(settings)}

    # Actor / content rules.
    deliveries = publish([m for _, m in REJECTS], topic=config.TOPIC_EVALUATIONS, validate_events=False)
    got = []
    for (expected, m), d in zip(REJECTS, deliveries):
        rows, _ = wait_until(settings, f"SELECT reason_code, reason_detail, message_id FROM {NS}.evaluations_rejected "
                                       "WHERE kafka_partition = %s AND kafka_offset = %s",
                             (d["partition"], d["offset"]), lambda r: len(r) == 1)
        got.append({"expected": expected, **rows[0], "partition": d["partition"], "offset": d["offset"]})
    leaked = doris_rows(settings, f"SELECT message_id FROM {NS}.evaluation_history WHERE message_id LIKE 'T99-EV91%%'")
    report["rejects"] = {"rows": got, "in_history": leaked}
    checks["actor_and_content_rules_rejected"] = all(g["reason_code"] == g["expected"] for g in got) and not leaked

    from league.stage3_e2e import Consumer, TopicPartition  # same client as stage 3a
    wanted = {(d["partition"], d["offset"]) for d in deliveries}
    consumer = Consumer({"bootstrap.servers": settings.kafka_bootstrap, "group.id": f"a3-evidence-{time.time_ns()}",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    consumer.assign([TopicPartition(config.TOPIC_REJECTED, p, 0) for p in range(config.TOPIC_PARTITIONS)])
    found = {}
    deadline = time.monotonic() + 30
    try:
        while time.monotonic() < deadline and len(found) < len(wanted):
            m = consumer.poll(1.0)
            if m is None or m.error():
                continue
            body = json.loads(m.value())
            src = (body.get("source_partition"), body.get("source_offset"))
            if body.get("source_topic") == config.TOPIC_EVALUATIONS and src in wanted:
                found[src] = {"reason_code": body["reason_code"], "record_id": body["record_id"],
                              "rejected_topic_partition": m.partition(), "rejected_topic_offset": m.offset()}
    finally:
        consumer.close()
    report["rejected_topic"] = list(found.values())
    checks["rejects_on_kafka_with_source_topic"] = len(found) == len(wanted)

    job_id = report["pipeline"]["job_id"]
    job = requests.get(f"{settings.flink_url}/jobs/{job_id}", timeout=10).json()
    cps = requests.get(f"{settings.flink_url}/jobs/{job_id}/checkpoints", timeout=10).json()
    report["flink"] = {"job_name": JOBS["evaluations"].name, "job_id": job_id, "state": job.get("state"),
                       "checkpoints": cps.get("counts")}
    checks["flink_job_running"] = job.get("state") == "RUNNING"
    snaps = {}
    for t in JOBS["evaluations"].tables:
        s = doris_rows(settings, f"SELECT snapshot_id, committed_at FROM {NS}.{t}$snapshots "
                                 "ORDER BY committed_at DESC LIMIT 1")
        snaps[t] = s[0] if s else None
    report["iceberg_latest_snapshots"] = snaps
    report["totals"] = doris_rows(settings, f"""SELECT
        (SELECT COUNT(*) FROM {NS}.evaluation_history) AS history,
        (SELECT COUNT(*) FROM {NS}.evaluation_versions) AS versions,
        (SELECT COUNT(*) FROM {NS}.evaluation_current) AS current_rows,
        (SELECT COUNT(*) FROM {NS}.evaluations_rejected) AS rejected""")[0]

    report["checks"] = checks
    report["all_ok"] = all(checks.values())
    report["finished_at"] = datetime.now(timezone.utc).isoformat()
    out = config.EVIDENCE_DIR / ("stage4a_evaluations_rerun.json" if already else "stage4a_evaluations.json")
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps(checks, indent=2))
    print(f"\nall_ok={report['all_ok']}  ->  {out.relative_to(config.ROOT)}")
    return 0 if report["all_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
