"""Replay test for the curated layer: same business result after a full replay.

1. Fingerprint the curated tables (row counts + MD5 over the sorted rows).
2. Cancel the curated job and DROP its tables (league.curated --reset logic).
3. Start it again without state: it replays bank.service.events from the
   earliest offset into fresh tables.
4. Wait until the new fingerprint equals the old one (or time out).

Processing-time columns (rejected_at) are left out of the fingerprint; every
other column must be identical, including which copy of a duplicate won.

Usage: uv run python -m league.replay_check   -> evidence/stage3a_replay.json
"""
from __future__ import annotations

import hashlib
import json
import time
from datetime import datetime, timezone

from league import config
from league.config import Settings, load_settings
from league.curated import reset_curated, start_curated_pipeline
from league.stage2_e2e import doris_rows

NS = f"{config.DORIS_CATALOG}.{config.LAKE_NAMESPACE}"
FINGERPRINT_SQL = {
    "service_events": f"SELECT * FROM {NS}.service_events ORDER BY event_id",
    "service_current": f"SELECT * FROM {NS}.service_current ORDER BY service_id",
    "service_events_rejected": f"SELECT reason_code, reason_detail, event_id, service_id, team_id, kafka_key, "
                               f"kafka_partition, kafka_offset, kafka_timestamp, payload "
                               f"FROM {NS}.service_events_rejected ORDER BY kafka_partition, kafka_offset",
    "event_id_quality": f"SELECT * FROM {NS}.event_id_quality ORDER BY event_id",
}


def fingerprint(settings: Settings) -> dict:
    out = {}
    for table, sql in FINGERPRINT_SQL.items():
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


def business_totals(settings: Settings) -> dict:
    return doris_rows(settings, f"""SELECT
        (SELECT COUNT(DISTINCT service_id) FROM {NS}.service_current) AS services,
        (SELECT COUNT(event_id) FROM {NS}.service_events) AS events,
        (SELECT COUNT(*) FROM {NS}.service_current WHERE is_closed) AS closed_services,
        (SELECT COUNT(*) FROM {NS}.service_events_rejected) AS rejected""")[0]


def main() -> int:
    settings = load_settings()
    report: dict = {"step": "stage3a_replay", "started_at": datetime.now(timezone.utc).isoformat()}
    report["before"] = {"fingerprint": fingerprint(settings), "totals": business_totals(settings)}
    report["reset"] = reset_curated(settings)
    report["pipeline"] = start_curated_pipeline(settings)

    start = time.monotonic()
    after = None
    while time.monotonic() - start < 240:
        time.sleep(5)
        after = fingerprint(settings)
        if after == report["before"]["fingerprint"]:
            break
    report["seconds_until_identical"] = round(time.monotonic() - start, 1)
    report["after"] = {"fingerprint": after, "totals": business_totals(settings)}
    report["checks"] = {
        "fingerprint_identical": after == report["before"]["fingerprint"],
        "totals_identical": report["after"]["totals"] == report["before"]["totals"],
        "started_without_state": report["pipeline"]["restored_from"] is None,
    }
    report["all_ok"] = all(report["checks"].values())
    report["finished_at"] = datetime.now(timezone.utc).isoformat()
    out = config.EVIDENCE_DIR / "stage3a_replay.json"
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps({k: report[k] for k in ("before", "after", "checks", "seconds_until_identical")},
                     indent=2, default=str))
    print(f"\nall_ok={report['all_ok']}  ->  {out.relative_to(config.ROOT)}")
    return 0 if report["all_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
