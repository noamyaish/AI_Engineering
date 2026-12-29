"""Stage 3 evidence: dimensions + curated job + data-quality edge cases.

Runs the scenarios that prove the curated-layer policies (acceptance tests
1-4 of section 13 and the section 5 questions), on test team T99 (not a
league member) so the demo league teams T01/T02 stay clean. Event ids are
fixed, so a rerun resends the same ids and must not change any state.

  S1  duplicate      same event_id + same content resent -> state unchanged
  S1b conflict       same event_id + different content   -> first copy kept, flagged
  S2  second service another service_id for the same (team, case) -> both stored,
                     only one is eligible (decided in Cube, stage 4)
  S3  late version   older event_version arrives after the newest -> history only
  S4  ownership      customer from branch 101 + representative from 202 -> rejected
  S5  bad records    missing field / invalid JSON / case mismatch -> rejected
  S6  ownership change a later event names another valid representative ->
                     opening ownership kept, service flagged

Usage: uv run python -m league.stage3_e2e
Writes evidence/stage3a_curated.json (first run) or
evidence/stage3a_curated_rerun.json (ids already present: proves idempotence).
"""
from __future__ import annotations

import json
import sys
import time
from datetime import datetime, timezone

import requests
from confluent_kafka import Consumer, TopicPartition

from league import config
from league.config import Settings, load_settings
from league.curated import CURATED_JOB_NAME, start_curated_pipeline
from league.dimensions import load_dimensions
from league.producer import make_producer, publish
from league.stage2_e2e import doris_rows

NS = f"{config.DORIS_CATALOG}.{config.LAKE_NAMESPACE}"
BASE = {
    "schema_version": 1, "case_id": "CASE-01", "team_id": "T99", "branch_id": "991",
    "manager_id": "M991", "representative_id": "R991A", "customer_id": "C991A",
    "service_type": "account_information", "priority": "normal", "channel": "chat",
}


def ev(event_id: str, service_id: str, event_type: str, version: int, status: str, occurred: str, **over) -> dict:
    e = {**BASE, "event_id": event_id, "service_id": service_id, "event_type": event_type,
         "event_version": version, "status": status, "occurred_at": occurred,
         "ingested_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    e.update(over)
    return e


# Main test service T99-S9001: open -> first response -> resolved -> closed.
LIFECYCLE = [
    ev("T99-E9001", "T99-S9001", "service_opened", 1, "open", "2026-12-15T09:00:00Z"),
    ev("T99-E9002", "T99-S9001", "first_response", 2, "in_progress", "2026-12-15T09:20:00Z"),
    ev("T99-E9003", "T99-S9001", "status_changed", 3, "resolved", "2026-12-15T10:00:00Z"),
    ev("T99-E9004", "T99-S9001", "status_changed", 4, "closed", "2026-12-15T10:30:00Z"),
]


def doris_one(settings: Settings, sql: str, args=()) -> dict | None:
    rows = doris_rows(settings, sql, args)
    return rows[0] if rows else None


def wait_until(settings: Settings, sql: str, args, predicate, timeout: float = 120):
    start = time.monotonic()
    last = None
    while time.monotonic() - start < timeout:
        last = doris_rows(settings, sql, args)
        if predicate(last):
            return last, round(time.monotonic() - start, 1)
        time.sleep(2)
    raise TimeoutError(f"condition not met in {timeout}s; last={last}\nSQL: {sql} {args}")


def current(settings: Settings, service_id: str) -> dict | None:
    return doris_one(settings, f"SELECT * FROM {NS}.service_current WHERE service_id = %s", (service_id,))


def quality(settings: Settings, event_id: str) -> dict | None:
    return doris_one(settings, f"SELECT * FROM {NS}.event_id_quality WHERE event_id = %s", (event_id,))


def team_totals(settings: Settings, team_id: str) -> dict:
    return doris_one(settings, f"""SELECT
        (SELECT COUNT(DISTINCT service_id) FROM {NS}.service_current WHERE team_id = %s) AS services,
        (SELECT COUNT(event_id) FROM {NS}.service_events WHERE team_id = %s) AS events,
        (SELECT COUNT(DISTINCT case_id) FROM {NS}.service_current WHERE team_id = %s) AS cases""",
                     (team_id, team_id, team_id))


def wait_rejected(settings: Settings, delivery: dict) -> tuple[dict, float]:
    rows, secs = wait_until(
        settings, f"SELECT reason_code, reason_detail, event_id, kafka_partition, kafka_offset "
                  f"FROM {NS}.service_events_rejected WHERE kafka_partition = %s AND kafka_offset = %s",
        (delivery["partition"], delivery["offset"]), lambda r: len(r) == 1)
    return rows[0], secs


def publish_raw(value: bytes, key: str) -> dict:
    """Send bytes that are not valid JSON (bypasses the producer's schema check)."""
    producer = make_producer(load_settings().kafka_bootstrap)
    out = {}

    def done(err, msg):
        out.update(error=str(err) if err else None, partition=msg.partition(), offset=msg.offset())

    producer.produce(config.TOPIC_EVENTS, key=key, value=value, on_delivery=done)
    if producer.flush(30) or out.get("error"):
        raise RuntimeError(f"raw publish failed: {out}")
    return {"topic": config.TOPIC_EVENTS, "key": key, **out}


def rejected_topic_messages(settings: Settings, wanted: set[tuple[int, int]], timeout: float = 30) -> list[dict]:
    """Read bank.service.rejected from the start; keep messages for the given source offsets."""
    consumer = Consumer({"bootstrap.servers": settings.kafka_bootstrap, "group.id": f"a3-evidence-{time.time_ns()}",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    consumer.assign([TopicPartition(config.TOPIC_REJECTED, p, 0) for p in range(config.TOPIC_PARTITIONS)])
    found: dict[tuple[int, int], dict] = {}
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline and len(found) < len(wanted):
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            body = json.loads(msg.value())
            # Messages from before stage 4a have no source_topic: they all came from the events topic.
            if body.get("source_topic", config.TOPIC_EVENTS) != config.TOPIC_EVENTS:
                continue
            src = (body.get("source_partition"), body.get("source_offset"))
            if src in wanted:
                found[src] = {"rejected_topic_partition": msg.partition(), "rejected_topic_offset": msg.offset(),
                              "key": msg.key().decode() if msg.key() else None,
                              "reason_code": body.get("reason_code"), "source_partition": src[0],
                              "source_offset": src[1]}
    finally:
        consumer.close()
    return list(found.values())


def strip_volatile(row: dict | None) -> dict | None:
    return None if row is None else {k: (str(v) if v is not None else None) for k, v in row.items()}


def main(argv: list[str]) -> int:
    settings = load_settings()
    report: dict = {"step": "stage3a_curated", "started_at": datetime.now(timezone.utc).isoformat(),
                    "test_team": "T99 (league_member = false)"}
    report["dimensions"] = load_dimensions(settings)
    report["pipeline"] = start_curated_pipeline(settings)
    checks: dict[str, bool] = {}

    # Dimension tables visible in Doris with the expected row counts.
    dims = {t: doris_one(settings, f"SELECT COUNT(*) AS n FROM {NS}.{t}")["n"] for t in report["dimensions"]["rows"]}
    report["dimension_counts_in_doris"] = dims
    checks["dimensions_loaded"] = dims == report["dimensions"]["rows"]

    # --- Base lifecycle -------------------------------------------------
    rerun = bool(doris_rows(settings, f"SELECT event_id FROM {NS}.service_events WHERE event_id = 'T99-E9001'"))
    report["mode"] = "rerun_same_event_ids" if rerun else "first_run"
    report["lifecycle_publish"] = publish(LIFECYCLE)
    rows, secs = wait_until(settings, f"SELECT state_version, status FROM {NS}.service_current WHERE service_id = %s",
                            ("T99-S9001",), lambda r: r and r[0]["state_version"] == 4)
    base = current(settings, "T99-S9001")
    report["lifecycle_state"] = {"seconds_until_visible": secs, "service_current": strip_volatile(base)}
    checks["lifecycle_closed_v4"] = base["status"] == "closed" and base["closure_event_id"] == "T99-E9004"

    # --- S1 duplicate: identical content, new ingested_at -----------------
    before = {"service_current": strip_volatile(current(settings, "T99-S9001")), "totals": team_totals(settings, "T99")}
    copies_before = (quality(settings, "T99-E9002") or {}).get("copies", 1)
    dup = dict(LIFECYCLE[1], ingested_at=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))
    s1_delivery = publish([dup])[0]
    _, secs = wait_until(settings, f"SELECT copies FROM {NS}.event_id_quality WHERE event_id = %s", ("T99-E9002",),
                         lambda r: r and r[0]["copies"] > copies_before)
    after = {"service_current": strip_volatile(current(settings, "T99-S9001")), "totals": team_totals(settings, "T99")}
    report["S1_duplicate"] = {"sent": s1_delivery, "seconds_until_processed": secs, "before": before, "after": after,
                              "event_id_quality": strip_volatile(quality(settings, "T99-E9002"))}
    checks["S1_duplicate_state_unchanged"] = before == after

    # --- S1b conflict: same id, different business content ----------------
    original_hash = doris_one(settings, f"SELECT content_hash FROM {NS}.service_events WHERE event_id = %s",
                              ("T99-E9003",))["content_hash"]
    conflict = dict(LIFECYCLE[2], channel="phone", status="closed")
    s1b_delivery = publish([conflict])[0]
    _, secs = wait_until(settings, f"SELECT distinct_contents FROM {NS}.event_id_quality WHERE event_id = %s",
                         ("T99-E9003",), lambda r: r and r[0]["distinct_contents"] >= 2)
    stored = doris_rows(settings, f"SELECT content_hash, channel, status FROM {NS}.service_events WHERE event_id = %s",
                        ("T99-E9003",))
    report["S1b_same_id_other_content"] = {"sent": s1b_delivery, "seconds_until_flagged": secs,
                                           "stored_rows": stored, "original_hash": original_hash,
                                           "event_id_quality": strip_volatile(quality(settings, "T99-E9003"))}
    checks["S1b_first_copy_kept_and_flagged"] = (len(stored) == 1 and stored[0]["content_hash"] == original_hash
                                                 and stored[0]["channel"] == "chat")

    # --- S2 second service for the same (team, case) -----------------------
    second = ev("T99-E9101", "T99-S9002", "service_opened", 1, "open", "2026-12-15T11:00:00Z",
                representative_id="R991B", customer_id="C991B")
    report["S2_publish"] = publish([second])
    wait_until(settings, f"SELECT service_id FROM {NS}.service_current WHERE service_id = %s", ("T99-S9002",), bool)
    same_case = doris_rows(settings, f"""SELECT service_id, opened_at, opening_event_id,
            ROW_NUMBER() OVER (PARTITION BY team_id, case_id ORDER BY opened_at, service_id) AS eligibility_rank
        FROM {NS}.service_current WHERE team_id = 'T99' AND case_id = 'CASE-01' ORDER BY eligibility_rank""")
    report["S2_second_service_same_case"] = {
        "services_for_case": same_case,
        "policy": "both services are kept (history is not deleted); only rank 1 - the earliest opened_at, "
                  "tie broken by service_id - is eligible for points. Applied in the Cube model (stage 4).",
    }
    checks["S2_both_kept_one_eligible"] = (len(same_case) == 2 and same_case[0]["service_id"] == "T99-S9001")

    # --- S3 late event with an older version ---------------------------------
    late = ev("T99-E9005", "T99-S9001", "status_changed", 2, "in_progress", "2026-12-15T09:40:00Z")
    before_late = current(settings, "T99-S9001")
    report["S3_publish"] = publish([late])
    wait_until(settings, f"SELECT event_id FROM {NS}.service_events WHERE event_id = %s", ("T99-E9005",), bool)
    _, _ = wait_until(settings, f"SELECT event_count FROM {NS}.service_current WHERE service_id = %s",
                      ("T99-S9001",), lambda r: r and r[0]["event_count"] >= 5)
    after_late = current(settings, "T99-S9001")
    report["S3_late_old_version"] = {
        "late_event": {"event_id": late["event_id"], "event_version": 2, "status": "in_progress"},
        "before": {k: str(before_late[k]) for k in ("state_version", "status", "last_event_id", "event_count")},
        "after": {k: str(after_late[k]) for k in ("state_version", "status", "last_event_id", "event_count",
                                                  "distinct_versions")},
        "policy": "stored in service_events (history); service_current keeps the highest version",
    }
    checks["S3_late_does_not_override"] = (after_late["state_version"] == 4 and after_late["status"] == "closed"
                                           and after_late["last_event_id"] == "T99-E9004")

    # --- S6 ownership change inside a service ---------------------------------
    # T99-S9002 was opened by R991B / C991B. A later event names R991A (valid
    # in the hierarchy, so not rejected): ownership stays with the opening
    # event and the service is flagged with ownership_variants = 2.
    handover = ev("T99-E9102", "T99-S9002", "status_changed", 2, "in_progress", "2026-12-15T11:30:00Z",
                  representative_id="R991A", customer_id="C991B")
    report["S6_publish"] = publish([handover])
    rows, _ = wait_until(settings, f"SELECT state_version FROM {NS}.service_current WHERE service_id = %s",
                         ("T99-S9002",), lambda r: r and r[0]["state_version"] == 2)
    s6 = current(settings, "T99-S9002")
    report["S6_ownership_change"] = {
        "service_current": {k: str(s6[k]) for k in ("representative_id", "opening_event_id", "state_version",
                                                    "status", "ownership_variants")},
        "policy": "ownership is taken from the opening event; a change is flagged, never applied silently",
    }
    checks["S6_ownership_kept_and_flagged"] = (s6["representative_id"] == "R991B" and s6["ownership_variants"] == 2
                                               and s6["status"] == "in_progress")

    # --- S4 ownership mismatch (acceptance test 4) ---------------------------
    bad_rep = {**BASE, "team_id": "T01", "event_id": "T01-E9001", "service_id": "T01-S9001", "branch_id": "101",
               "manager_id": "M101", "representative_id": "R202A", "customer_id": "C101A",
               "event_type": "service_opened", "event_version": 1, "status": "open",
               "occurred_at": "2026-12-15T12:00:00Z", "ingested_at": "2026-12-15T12:00:01Z"}
    bad_cust = dict(bad_rep, event_id="T01-E9002", representative_id="R101A", customer_id="C202A")
    s4 = publish([bad_rep, bad_cust])
    s4_rows = [wait_rejected(settings, d)[0] for d in s4]
    leaked = doris_rows(settings, f"SELECT event_id FROM {NS}.service_events WHERE event_id IN ('T01-E9001','T01-E9002')")
    report["S4_ownership_mismatch"] = {"sent": s4, "rejected": s4_rows, "rows_in_service_events": leaked}
    checks["S4_rejected_with_reason"] = ([r["reason_code"] for r in s4_rows]
                                         == ["REPRESENTATIVE_OWNERSHIP_MISMATCH", "CUSTOMER_BRANCH_MISMATCH"]
                                         and not leaked)

    # --- S5 malformed records ------------------------------------------------
    missing = ev("T99-E9201", "T99-S9003", "service_opened", 1, "open", "2026-12-15T13:00:00Z")
    del missing["customer_id"]
    wrong_case = ev("T99-E9202", "T99-S9004", "service_opened", 1, "open", "2026-12-15T13:05:00Z",
                    service_type="card_block")
    s5 = publish([missing, wrong_case], validate_events=False)
    s5.append(publish_raw(b'{"event_id": "T99-E9203", broken', key="T99:T99-S9005"))
    s5_rows = [wait_rejected(settings, d)[0] for d in s5]
    report["S5_malformed"] = {"sent": s5, "rejected": s5_rows}
    checks["S5_rejected_with_reason"] = ([r["reason_code"] for r in s5_rows]
                                         == ["MISSING_FIELD", "CASE_ATTRIBUTE_MISMATCH", "INVALID_JSON"])

    # --- Rejects also on the Kafka topic --------------------------------------
    wanted = {(d["partition"], d["offset"]) for d in s4 + s5}
    on_topic = rejected_topic_messages(settings, wanted)
    report["rejected_topic"] = {"topic": config.TOPIC_REJECTED, "messages": on_topic}
    checks["rejects_on_kafka_topic"] = len(on_topic) == len(wanted)

    # --- Flink job + Iceberg snapshots ---------------------------------------
    job = requests.get(f"{settings.flink_url}/jobs/{report['pipeline']['job_id']}", timeout=10).json()
    cps = requests.get(f"{settings.flink_url}/jobs/{report['pipeline']['job_id']}/checkpoints", timeout=10).json()
    report["flink"] = {"job_name": CURATED_JOB_NAME, "job_id": report["pipeline"]["job_id"], "state": job.get("state"),
                       "checkpoints": cps.get("counts"),
                       "latest_checkpoint_id": ((cps.get("latest") or {}).get("completed") or {}).get("id")}
    checks["flink_job_running"] = job.get("state") == "RUNNING"
    snaps = {}
    for t in ("service_events", "service_current", "service_events_rejected", "event_id_quality"):
        s = doris_rows(settings, f"SELECT snapshot_id, committed_at, operation FROM {NS}.{t}$snapshots "
                                 "ORDER BY committed_at DESC LIMIT 1")
        snaps[t] = s[0] if s else None
    report["iceberg_latest_snapshots"] = snaps
    report["totals"] = {"T99": team_totals(settings, "T99"),
                        "rejected_by_reason": doris_rows(settings, f"SELECT reason_code, COUNT(*) AS n FROM "
                                                                   f"{NS}.service_events_rejected GROUP BY reason_code "
                                                                   "ORDER BY reason_code")}

    report["checks"] = checks
    report["all_ok"] = all(checks.values())
    report["finished_at"] = datetime.now(timezone.utc).isoformat()
    config.EVIDENCE_DIR.mkdir(exist_ok=True)
    # Keep the first-run evidence; a rerun (same ids resent) gets its own file.
    out = config.EVIDENCE_DIR / ("stage3a_curated_rerun.json" if rerun else "stage3a_curated.json")
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps(checks, indent=2))
    print(f"\nall_ok={report['all_ok']}  ->  {out.relative_to(config.ROOT)}")
    return 0 if report["all_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
