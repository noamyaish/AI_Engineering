"""Replay test for the curated layer: same business result after a full replay.

1. Fingerprint the curated tables (row counts + MD5 over the sorted rows).
2. Cancel the curated job and DROP its tables (league.curated --reset logic).
3. Start it again without state: it replays bank.service.events from the
   earliest offset into fresh tables.
4. Wait until the new fingerprint equals the old one (or time out).

Processing-time columns (rejected_at) are left out of the fingerprint; every
other column must be identical, including which copy of a duplicate won.

Usage: uv run python -m league.replay_check                -> evidence/stage3a_replay.json
       uv run python -m league.replay_check evaluations    -> evidence/stage4a_replay.json
"""
from __future__ import annotations

import hashlib
import json
import sys
import time
from datetime import datetime, timezone

from league import config
from league.config import Settings, load_settings
from league.curated import reset_job, start_job
from league.stage2_e2e import doris_rows

NS = f"{config.DORIS_CATALOG}.{config.LAKE_NAMESPACE}"
FINGERPRINT_SQL_EVENTS = {
    "service_events": f"SELECT * FROM {NS}.service_events ORDER BY event_id",
    "service_current": f"SELECT * FROM {NS}.service_current ORDER BY service_id",
    "service_events_rejected": f"SELECT reason_code, reason_detail, event_id, service_id, team_id, kafka_key, "
                               f"kafka_partition, kafka_offset, kafka_timestamp, payload "
                               f"FROM {NS}.service_events_rejected ORDER BY kafka_partition, kafka_offset",
    "event_id_quality": f"SELECT * FROM {NS}.event_id_quality ORDER BY event_id",
}
FINGERPRINT_SQL_EVALUATIONS = {
    "evaluation_history": f"SELECT * FROM {NS}.evaluation_history ORDER BY message_id",
    "evaluation_versions": f"SELECT * FROM {NS}.evaluation_versions ORDER BY evaluation_id, evaluation_version",
    "evaluation_current": f"SELECT * FROM {NS}.evaluation_current ORDER BY service_id",
    "evaluations_rejected": f"SELECT reason_code, reason_detail, message_id, evaluation_id, service_id, team_id, "
                            f"actor_id, kafka_key, kafka_partition, kafka_offset, kafka_timestamp, payload "
                            f"FROM {NS}.evaluations_rejected ORDER BY kafka_partition, kafka_offset",
    "evaluation_message_quality": f"SELECT * FROM {NS}.evaluation_message_quality ORDER BY message_id",
}
FINGERPRINT_SQL = FINGERPRINT_SQL_EVENTS
TARGETS = {
    "events": (FINGERPRINT_SQL_EVENTS, "stage3a_replay.json"),
    "evaluations": (FINGERPRINT_SQL_EVALUATIONS, "stage4a_replay.json"),
}


def fingerprint(settings: Settings, queries: dict | None = None) -> dict:
    out = {}
    for table, sql in (queries or FINGERPRINT_SQL).items():
        try:
            rows = doris_rows(settings, sql)
        except Exception:  # table not created yet during the replay
            rows = None
        if rows is None:
            out[table] = {"rows": None, "md5": None}
            continue
        blob = json.dumps(rows, sort_keys=True, default=str, ensure_ascii=False)
        out[table] = {"rows": len(rows), "md5": hashlib.md5(blob.encode()).hexdigest()}
    return out


def business_totals(settings: Settings, job: str = "events") -> dict:
    if job == "evaluations":
        return doris_rows(settings, f"""SELECT
        (SELECT COUNT(*) FROM {NS}.evaluation_history) AS messages,
        (SELECT COUNT(*) FROM {NS}.evaluation_versions) AS versions,
        (SELECT COUNT(*) FROM {NS}.evaluation_current WHERE is_active) AS active_evaluations,
        (SELECT COUNT(*) FROM {NS}.evaluations_rejected) AS rejected""")[0]
    return doris_rows(settings, f"""SELECT
        (SELECT COUNT(DISTINCT service_id) FROM {NS}.service_current) AS services,
        (SELECT COUNT(event_id) FROM {NS}.service_events) AS events,
        (SELECT COUNT(*) FROM {NS}.service_current WHERE is_closed) AS closed_services,
        (SELECT COUNT(*) FROM {NS}.service_events_rejected) AS rejected""")[0]


def replay(settings: Settings, job: str, timeout: float = 240) -> dict:
    queries = TARGETS[job][0]
    report: dict = {"step": f"replay_{job}", "started_at": datetime.now(timezone.utc).isoformat()}
    report["before"] = {"fingerprint": fingerprint(settings, queries), "totals": business_totals(settings, job)}
    report["reset"] = reset_job(settings, job)
    report["pipeline"] = start_job(settings, job)

    start = time.monotonic()
    after = None
    while time.monotonic() - start < timeout:
        time.sleep(5)
        after = fingerprint(settings, queries)
        if after == report["before"]["fingerprint"]:
            break
    report["seconds_until_identical"] = round(time.monotonic() - start, 1)
    report["after"] = {"fingerprint": after, "totals": business_totals(settings, job)}
    report["checks"] = {
        "fingerprint_identical": after == report["before"]["fingerprint"],
        "totals_identical": report["after"]["totals"] == report["before"]["totals"],
        "started_without_state": report["pipeline"]["restored_from"] is None,
    }
    report["all_ok"] = all(report["checks"].values())
    report["finished_at"] = datetime.now(timezone.utc).isoformat()
    return report


def main(argv: list[str]) -> int:
    job = argv[0] if argv else "events"
    report = replay(load_settings(), job)
    out = config.EVIDENCE_DIR / TARGETS[job][1]
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps({k: report[k] for k in ("before", "after", "checks", "seconds_until_identical")},
                     indent=2, default=str))
    print(f"\nall_ok={report['all_ok']}  ->  {out.relative_to(config.ROOT)}")
    return 0 if report["all_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
