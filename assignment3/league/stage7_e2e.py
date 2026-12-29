"""Stage 7: two rounds, one correction, a duplicate, recovery and the central league.

rounds   (this team's stack, round 1 already loaded) - acceptance test 15
  B1  state after round 1: league, checkpoint, Iceberg snapshot ids, counts
  B2  publish round 2 into the running jobs; measure Iceberg -> Doris -> Cube -> Superset
  B3  the snapshots of B1 are still readable and still hold the old counts
  B4  correct one evaluation: the draft changes nothing, the approval does
  B5  resend a closing event and an approval: the league does not move
  B6  oracle comparison, then export both teams (exports/<team>/team_service_results.jsonl)

central  (a second, clean stack built from Git) - acceptance tests 16, 18, 19
  Z   clean build: both teams are in the league with 0
  X   files that must be refused; nothing of them reaches Kafka
  I1  import T01; stop the Flink TaskManager; import T02 while it is down;
      start it again: the jobs resume from their checkpoint, nothing is lost
  I2  import the same files again, then resend every message: same league
  R   drop the curated tables and replay both topics from offset 0: same tables, same league

The central run refuses to start in the team's own project, and in a league
that already has services.

Usage: uv run python -m league.stage7_e2e rounds
       COMPOSE_PROJECT_NAME=a3-central uv run python -m league.stage7_e2e central <exports dir>
Writes evidence/stage7_rounds.json / evidence/stage7_central.json.
"""
from __future__ import annotations

import copy
import json
import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import requests
from confluent_kafka import Consumer, TopicPartition

from league import config, superset_setup
from league.config import Settings, load_settings
from league.curated import start_job
from league.demo_round import CORRECTED_SERVICE, correction_messages, publish_round, round_messages
from league.dimensions import load_dimensions
from league.pipeline import start_raw_pipeline
from league.producer import publish
from league.replay_check import replay
from league.results_exchange import Central, dump_lines, export_team, head_commit, load_lines
from league.stage2_e2e import doris_rows, flink_job
from league.stage3_e2e import wait_until
from league.stage4b_e2e import League, compare_with_oracle, dec, team

NS = f"{config.DORIS_CATALOG}.{config.LAKE_NAMESPACE}"
TEAMS = ("T01", "T02")
SNAPSHOT_TABLES = ("service_events", "service_current", "evaluation_current")
AFTER_ROUND_1 = {"T01": Decimal("47.5"), "T02": Decimal("47.5")}
AFTER_ROUND_2 = {"T01": Decimal("92"), "T02": Decimal("92.5")}
AFTER_CORRECTION = {"T01": Decimal("92"), "T02": Decimal("90.5")}


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def scores(table: list[dict]) -> dict[str, Decimal]:
    return {r["team_id"]: dec(r["league_score"]) for r in table}


def snapshots(settings: Settings) -> dict:
    """Current Iceberg snapshot of each table and the league teams' rows in it."""
    out = {}
    for t in SNAPSHOT_TABLES:
        s = doris_rows(settings, f"SELECT snapshot_id, committed_at FROM {NS}.{t}$snapshots "
                                 "ORDER BY committed_at DESC LIMIT 1")
        out[t] = {"snapshot_id": s[0]["snapshot_id"], "committed_at": str(s[0]["committed_at"]),
                  "rows": rows_in(settings, t, s[0]["snapshot_id"])} if s else None
    return out


def rows_in(settings: Settings, table: str, snapshot_id: int) -> int:
    return doris_rows(settings, f"SELECT COUNT(*) AS n FROM {NS}.{table} FOR VERSION AS OF {int(snapshot_id)} "
                                "WHERE team_id IN ('T01', 'T02')")[0]["n"]


def state(settings: Settings, lg: League) -> dict:
    table = lg.table()
    return {"at": now(), "league": table, "sum_of_points": str(sum(dec(r["total_points"]) for r in table)),
            "snapshots": snapshots(settings)}


def job_state(settings: Settings, jobs: dict[str, str]) -> dict:
    return {name: flink_job(settings, jid) for name, jid in jobs.items()}


def start_jobs(settings: Settings) -> dict[str, str]:
    return {"raw": start_raw_pipeline(settings)["job_id"],
            **{j: start_job(settings, j)["job_id"] for j in ("events", "evaluations")}}


def finish(report: dict, checks: dict, name: str) -> int:
    report |= {"checks": checks, "all_ok": all(checks.values()), "finished_at": now()}
    out = config.EVIDENCE_DIR / name
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps(checks, indent=2))
    print(f"\nall_ok={report['all_ok']}  ->  {out.relative_to(config.ROOT)}")
    return 0 if report["all_ok"] else 1


# -------------------------------------------------------------------- rounds

def superset_scores(sp, chart_id: int) -> dict[str, Decimal]:
    return {r["team_id"]: dec(r["league_score"]) for r in superset_setup.chart_data(sp, chart_id)}


def rounds(settings: Settings) -> int:
    report: dict = {"step": "stage7_rounds", "started_at": now(), "compose_project": config.COMPOSE_PROJECT}
    checks: dict[str, bool] = {}
    lg = League(settings)
    if scores(lg.table()) != AFTER_ROUND_1:
        print(f"The league is not in its round 1 state: {scores(lg.table())}. Round 2 is probably loaded already; "
              "evidence/stage7_rounds.json was not touched.", file=sys.stderr)
        return 2
    jobs = start_jobs(settings)
    sp = superset_setup.Superset(settings)
    table_chart = superset_setup.setup(settings)["charts"]["table"]

    # B1
    before = report["B1_after_round_1"] = {**state(settings, lg), "jobs": job_state(settings, jobs)}

    # B2
    active_sql = f"SELECT COUNT(*) AS n FROM {NS}.evaluation_current WHERE is_active AND team_id IN ('T01', 'T02')"
    expected_active = doris_rows(settings, active_sql)[0]["n"] + len(round_messages(2)["evaluations"]) // 2
    sent_at = time.time()
    report["B2_round_2"] = {"published": publish_round(2)}
    wait_until(settings, active_sql, (), lambda r: r and r[0]["n"] >= expected_active, 180)
    doris_s = time.time() - sent_at
    lg.wait(lg.table, lambda t: scores(t) == AFTER_ROUND_2, "round 2 league")
    cube_s = time.time() - sent_at
    while superset_scores(sp, table_chart) != AFTER_ROUND_2:
        if time.time() - sent_at > 300:
            raise TimeoutError("Superset does not show round 2")
        time.sleep(2)
    after = report["B2_round_2"] | {**state(settings, lg), "jobs": job_state(settings, jobs)}
    committed = datetime.fromisoformat(after["snapshots"]["evaluation_current"]["committed_at"])
    committed = committed if committed.tzinfo else committed.replace(tzinfo=timezone.utc)
    after["seconds_after_publish"] = {
        "iceberg_commit_of_the_current_snapshot": round(committed.timestamp() - sent_at, 1),
        "visible_in_doris": round(doris_s, 1), "visible_in_cube": round(cube_s, 1),
        "visible_in_superset_chart_data": round(time.time() - sent_at, 1),
        "note": "polled in this order, so each number includes the wait for the previous one"}
    report["B2_round_2"] = after
    checks["test15_league_changed_as_planned"] = scores(after["league"]) == AFTER_ROUND_2
    checks["test15_leader_changed"] = (team(before["league"], "T01")["league_rank"] == "1"
                                       and team(after["league"], "T02")["league_rank"] == "1")
    checks["test15_same_jobs_after_a_checkpoint"] = all(
        after["jobs"][n]["state"] == "RUNNING" and before["jobs"][n]["latest_checkpoint_id"]
        and after["jobs"][n]["latest_checkpoint_id"] > before["jobs"][n]["latest_checkpoint_id"] for n in jobs)

    # B3
    old = {t: {"snapshot_id": s["snapshot_id"], "rows_then": s["rows"], "rows_read_now": rows_in(settings, t, s["snapshot_id"]),
               "rows_in_current_snapshot": after["snapshots"][t]["rows"]} for t, s in before["snapshots"].items()}
    report["B3_earlier_snapshots"] = old
    checks["test15_earlier_snapshot_still_readable"] = all(
        o["rows_then"] == o["rows_read_now"] < o["rows_in_current_snapshot"] for o in old.values())

    # B4
    draft, approval = correction_messages()
    v1 = lg.service(CORRECTED_SERVICE)
    report["B4_correction"] = {"service_before": v1, "draft_sent": publish([draft], topic=config.TOPIC_EVALUATIONS)}
    wait_until(settings, f"SELECT 1 FROM {NS}.evaluation_versions WHERE evaluation_id = %s AND evaluation_version = 2",
               (draft["evaluation_id"],), bool)
    time.sleep(12)
    with_draft = lg.table()
    report["B4_correction"]["approval_sent"] = publish([approval], topic=config.TOPIC_EVALUATIONS)
    corrected, secs = lg.wait(lg.table, lambda t: scores(t) == AFTER_CORRECTION, "correction")
    history = doris_rows(settings, f"SELECT evaluation_version, customer_rating, rationale FROM {NS}.evaluation_versions "
                                   "WHERE service_id = %s ORDER BY evaluation_version", (CORRECTED_SERVICE,))
    report["B4_correction"] |= {"league_with_draft": with_draft, "league_after": corrected, "seconds_to_cube": secs,
                                "service_after": lg.service(CORRECTED_SERVICE), "versions_kept": history}
    checks["correction_draft_changes_nothing"] = with_draft == after["league"]
    checks["correction_changes_the_league"] = (scores(corrected) == AFTER_CORRECTION
                                               and team(corrected, "T01")["league_rank"] == "1")
    checks["correction_keeps_version_1"] = [h["evaluation_version"] for h in history] == [1, 2]

    # B5
    event = next(e for e in round_messages(2)["events"] if e["event_id"] == "T02-E1104")
    message = next(m for m in round_messages(2)["evaluations"] if m["message_id"] == "T02-EV1102")
    sent = publish([event]) + publish([message], topic=config.TOPIC_EVALUATIONS)
    seen = [wait_until(settings, f"SELECT * FROM {NS}.{t} WHERE {k} = %s", (i,), lambda r: r and r[0]["copies"] >= 2)[0][0]
            for t, k, i in (("event_id_quality", "event_id", "T02-E1104"),
                            ("evaluation_message_quality", "message_id", "T02-EV1102"))]
    time.sleep(12)
    report["B5_duplicate"] = {"sent": sent, "seen_twice": seen, "league_after": lg.table()}
    checks["duplicate_changes_nothing"] = report["B5_duplicate"]["league_after"] == corrected

    # B6
    report["oracle"] = compare_with_oracle(settings, lg)
    checks["cube_matches_oracle"] = not (report["oracle"]["service_mismatches"] or report["oracle"]["league_mismatches"])
    commit, report["exports"] = head_commit(), {}
    for t in TEAMS:
        path = config.ROOT / "exports" / t / "team_service_results.jsonl"
        lines = export_team(settings, t, commit, load_lines(path) if path.exists() else None)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(dump_lines(lines), encoding="utf-8")
        report["exports"][t] = {"file": str(path.relative_to(config.ROOT)), "lines": len(lines), "submission_commit": commit,
                                "with_service": sum(x["service"] is not None for x in lines),
                                "approved": sum(any(e["status"] == "approved" for e in x["evaluations"]) for x in lines)}
    checks["export_20_lines_per_team"] = all(e["lines"] == 20 for e in report["exports"].values())
    report["final"] = state(settings, lg)
    return finish(report, checks, "stage7_rounds.json")


# ------------------------------------------------------------------- central

def kafka_end_offsets(settings: Settings) -> dict[str, int]:
    consumer = Consumer({"bootstrap.servers": settings.kafka_bootstrap, "group.id": "stage7-offsets"})
    try:
        return {f"{t}/{p}": consumer.get_watermark_offsets(TopicPartition(t, p), timeout=10)[1]
                for t in (config.TOPIC_EVENTS, config.TOPIC_EVALUATIONS) for p in range(config.TOPIC_PARTITIONS)}
    finally:
        consumer.close()


def flink_capacity(settings: Settings) -> dict:
    """TaskManagers and running tasks. The job state alone is not enough: a job that waits
    for a TaskManager is still reported as RUNNING, with its tasks only scheduled."""
    jobs = requests.get(settings.flink_url + "/jobs/overview", timeout=10).json()["jobs"]
    return {"taskmanagers": requests.get(settings.flink_url + "/overview", timeout=10).json()["taskmanagers"],
            "running_tasks": sum(j["tasks"]["running"] for j in jobs)}


def compose(*args: str) -> str:
    return subprocess.run(["docker", "compose", "-p", config.COMPOSE_PROJECT, "-f", str(config.COMPOSE_FILE), *args],
                          cwd=config.ROOT, check=True, capture_output=True, text=True).stdout


def bad_files(t01: list[dict], t02: list[dict]) -> dict[str, tuple[str, list[dict]]]:
    """name -> (expected reason, lines). Each differs from a good file in one thing."""
    def change(lines, fn):
        lines = copy.deepcopy(lines)
        fn(lines)
        return lines

    scored = next(i for i, x in enumerate(t02) if x["evaluations"])

    def approver(name):
        return lambda x: x[scored]["evaluations"][0].update(approver_id=name)

    as_t99 = json.loads(json.dumps(t01).replace("T01", "T99"))
    return {
        "unregistered_team": ("TEAM_NOT_REGISTERED", as_t99),
        "other_commit": ("SUBMISSION_COMMIT_MISMATCH", change(t01, lambda x: [i.update(submission_commit="f" * 40) for i in x])),
        "approver_without_authority_for_team": ("UNAUTHORIZED_ACTOR", change(t02, approver("EVAL02"))),
        "representative_as_approver": ("REPRESENTATIVE_CANNOT_EVALUATE", change(t02, approver("R201A"))),
        "claims_official": ("OFFICIAL_NOT_AUTHORIZED",
                            change(t02, lambda x: x[scored]["evaluations"][0].update(data_origin="official"))),
        "ready_made_score": ("CONTRACT_VIOLATION", change(t01, lambda x: x[0].update(league_score=100))),
        "nineteen_lines": ("CASES_NOT_EXACTLY_20", t01[:-1]),
        "case_twice": ("CASES_NOT_EXACTLY_20", [*t01[:-1], t01[0]]),
        "foreign_customer": ("CUSTOMER_BRANCH_MISMATCH",
                             change(t01, lambda x: x[0]["service"].update(customer_id="C202A"))),
    }


def league_now(lg: League) -> list[dict]:
    time.sleep(12)  # one checkpoint after the last message
    return lg.table()


def central(settings: Settings, exports: Path) -> int:
    if not os.environ.get("COMPOSE_PROJECT_NAME") or config.COMPOSE_PROJECT == "a3-bank-league":
        print("Set COMPOSE_PROJECT_NAME to the project of the central copy; this run stops a component "
              "and drops tables, so it does not run in the team's own stack.", file=sys.stderr)
        return 2
    report: dict = {"step": "stage7_central", "started_at": now(), "compose_project": config.COMPOSE_PROJECT,
                    "git_commit": head_commit(), "files_not_in_that_commit": subprocess.run(
                        ["git", "status", "--porcelain", "."], cwd=config.ROOT, check=True, capture_output=True,
                        text=True).stdout.splitlines()}
    checks: dict[str, bool] = {}
    t01, t02 = (load_lines(exports / t / "team_service_results.jsonl") for t in TEAMS)

    # Z
    report["dimensions"] = load_dimensions(settings)["rows"]
    jobs = start_jobs(settings)
    lg = League(settings)
    clean = lg.wait(lg.table, lambda t: len(t) == 2, "clean league")[0]
    services = doris_rows(settings, f"SELECT COUNT(*) AS n FROM {NS}.service_current")[0]["n"]
    report["Z_clean_build"] = {"league": clean, "services": services, "jobs": job_state(settings, jobs)}
    if services:
        print("The central league already has services; start from a clean build.", file=sys.stderr)
        return 2
    checks["clean_build_both_teams_at_0"] = scores(clean) == {"T01": 0, "T02": 0}
    totals = {int(r["TeamLeague.cases_total"]) for r in lg.cube.load({"dimensions": ["TeamLeague.cases_total"]})}
    checks["clean_build_denominator_20"] = totals == {20}

    # X
    desk = Central()
    for t, lines in zip(TEAMS, (t01, t02)):
        desk.register(t, lines[0]["submission_commit"])
    offsets = kafka_end_offsets(settings)
    report["X_refused"] = {}
    for name, (reason, lines) in bad_files(t01, t02).items():
        result = desk.import_lines(lines)
        report["X_refused"][name] = {"expected": reason, **result}
        checks[f"test19_refused_{name}"] = not result["accepted"] and reason in {p["reason"] for p in result["problems"]}
    report["X_kafka_end_offsets"] = {"before": offsets, "after": kafka_end_offsets(settings)}
    checks["test19_nothing_reached_kafka"] = offsets == report["X_kafka_end_offsets"]["after"]

    # I1
    report["I1_import_T01"] = desk.import_lines(t01)
    only_t01, _ = lg.wait(lg.table, lambda t: scores(t)["T01"] == AFTER_CORRECTION["T01"], "T01 imported")
    compose("stop", "taskmanager")
    # A checkpoint may still finish during the shutdown, so the baseline is taken once it is gone.
    lg.wait(lambda: flink_capacity(settings), lambda c: c == {"taskmanagers": 0, "running_tasks": 0}, "TaskManager gone")
    stopped, at_stop = now(), job_state(settings, jobs)
    report["I1_import_T02_while_down"] = desk.import_lines(t02)
    time.sleep(15)
    while_down = lg.table()
    down_jobs, capacity = job_state(settings, jobs), flink_capacity(settings)
    compose("start", "taskmanager")
    started = time.monotonic()
    final, _ = lg.wait(lg.table, lambda t: scores(t) == AFTER_CORRECTION, "T02 after the restart", 300)
    league_s = round(time.monotonic() - started, 1)
    sent = sum(kafka_end_offsets(settings)[f"{config.TOPIC_EVENTS}/{p}"] for p in range(config.TOPIC_PARTITIONS))
    # The raw job commits on its own checkpoint; one more after that would show a double write.
    wait_until(settings, f"SELECT COUNT(*) AS n FROM {NS}.service_events_raw", (), lambda r: r[0]["n"] >= sent)
    time.sleep(12)
    recovered = job_state(settings, jobs)
    raw = doris_rows(settings, f"SELECT COUNT(*) AS n, COUNT(DISTINCT CONCAT(kafka_partition, '/', kafka_offset)) AS d "
                               f"FROM {NS}.service_events_raw")[0]
    report["I1_recovery"] = {
        "league_before_stop": only_t01, "taskmanager_stopped_at": stopped, "jobs_when_stopped": at_stop,
        "league_while_down": while_down, "jobs_while_down": down_jobs, "flink_while_down": capacity,
        "seconds_from_start_to_correct_league": league_s,
        "league_after": final, "jobs_after": recovered, "raw_rows": raw, "events_in_kafka": sent}
    checks["test16_nothing_processed_while_down"] = (
        while_down == only_t01 and capacity == {"taskmanagers": 0, "running_tasks": 0}
        and all(down_jobs[n]["latest_checkpoint_id"] == at_stop[n]["latest_checkpoint_id"] for n in jobs))
    checks["test16_same_jobs_resumed_from_checkpoint"] = all(
        recovered[n]["state"] == "RUNNING" and recovered[n]["checkpoints"]["restored"] >= 1
        and recovered[n]["latest_checkpoint_id"] > at_stop[n]["latest_checkpoint_id"] for n in jobs)
    checks["test16_no_event_lost_or_doubled"] = raw["n"] == raw["d"] == sent

    # I2
    again = [desk.import_lines(x) for x in (t01, t02)]
    after_again = league_now(lg)
    resent = [desk.import_lines(x, resend=True) for x in (t01, t02)]
    wait_until(settings, f"SELECT COUNT(*) AS n FROM {NS}.evaluation_message_quality WHERE copies >= 2", (),
               lambda r: r and r[0]["n"] >= 80)
    after_resend = league_now(lg)
    report["I2_import_again"] = {"same_files": again, "league_after": after_again,
                                 "every_message_resent": resent, "league_after_resend": after_resend}
    checks["test18_second_import_sends_nothing"] = all(r["accepted"] and r["messages_sent"] == 0 for r in again)
    checks["test18_same_league_after_second_import"] = after_again == after_resend == final
    t02_row = team(final, "T02")
    checks["test18_unapproved_case_is_0_of_20"] = (int(t02_row["approved_cases"]) == 19
                                                   and dec(t02_row["league_score"]) == dec(t02_row["total_points"]) / 20)

    # R
    with ThreadPoolExecutor(2) as pool:  # two independent jobs with separate tables
        report["R_replay"] = dict(zip(("events", "evaluations"),
                                      pool.map(lambda j: replay(settings, j), ("events", "evaluations"))))
    report["R_replay"]["league_after"] = league_now(lg)
    checks["test16_replay_identical_tables"] = all(report["R_replay"][j]["all_ok"] for j in ("events", "evaluations"))
    checks["test16_replay_same_league"] = report["R_replay"]["league_after"] == final
    report["oracle"] = compare_with_oracle(settings, lg)
    checks["cube_matches_oracle"] = not (report["oracle"]["service_mismatches"] or report["oracle"]["league_mismatches"])
    report["final_league"] = lg.table()
    return finish(report, checks, "stage7_central.json")


def main(argv: list[str]) -> int:
    if argv == ["rounds"]:
        return rounds(load_settings())
    if argv[:1] == ["central"] and len(argv) == 2:
        return central(load_settings(), Path(argv[1]))
    print(__doc__)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
