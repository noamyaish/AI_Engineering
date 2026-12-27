"""Stage 2: one service event end to end, with evidence.

  producer -> Kafka (partition, offset) -> Flink job (checkpoint)
  -> Iceberg table via Polaris (snapshot) -> files in MinIO -> Doris SQL

The event is the sample from section 5 of the assignment (T01-E0001). It is
sent only if the raw table does not already hold it, so re-running this check
does not add records; `--resend` deliberately sends it again (raw keeps both
copies - deduplication belongs to the curated layer of stage 3).
Doris is queried as cube_reader (SELECT only), i.e. the same path Cube uses.

Usage: uv run python -m league.stage2_e2e [--resend]
"""
from __future__ import annotations

import json
import os
import sys
import time
from datetime import datetime, timezone

import requests

from league import config
from league.bootstrap import Polaris, doris_connect
from league.config import Settings, load_settings
from league.pipeline import start_raw_pipeline
from league.producer import publish
from league.s3 import list_objects

TABLE = "service_events_raw"
DORIS_TABLE = f"{config.DORIS_CATALOG}.{config.LAKE_NAMESPACE}.{TABLE}"
EVENT_FILE = config.ROOT / "contracts" / "examples" / "service_event.json"
COLUMNS = ("kafka_topic, kafka_partition, kafka_offset, kafka_key, event_id, service_id, team_id, "
           "case_id, event_type, event_version, occurred_at, kafka_timestamp, flink_received_at")


def doris_rows(settings: Settings, sql: str, args=()) -> list[dict]:
    conn = doris_connect(settings, user=settings.doris_cube_user, password=settings.doris_cube_password)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, args)
            return list(cur.fetchall())
    finally:
        conn.close()


def table_exists(settings: Settings) -> bool:
    rows = doris_rows(settings, f"SHOW TABLES FROM {config.DORIS_CATALOG}.{config.LAKE_NAMESPACE}")
    return any(TABLE in row.values() for row in rows)


def wait_for_row(settings: Settings, partition: int, offset: int, timeout: float = 120) -> tuple[dict, float]:
    started = time.monotonic()
    while time.monotonic() - started < timeout:
        if table_exists(settings):
            rows = doris_rows(settings, f"SELECT {COLUMNS} FROM {DORIS_TABLE} "
                                        "WHERE kafka_partition = %s AND kafka_offset = %s", (partition, offset))
            if rows:
                return rows[0], round(time.monotonic() - started, 1)
        time.sleep(3)
    raise TimeoutError(f"Kafka record {partition}/{offset} did not appear in Doris within {timeout}s")


def iceberg_table(settings: Settings) -> dict:
    """Load table metadata from Polaris as the read-only doris_reader principal."""
    polaris = Polaris(settings)
    reader = (os.environ["A3_POLARIS_DORIS_CLIENT_ID"], os.environ["A3_POLARIS_DORIS_CLIENT_SECRET"])
    meta = polaris.call("GET", f"/api/catalog/v1/{config.POLARIS_CATALOG}/namespaces/"
                               f"{config.LAKE_NAMESPACE}/tables/{TABLE}", token=polaris.token(reader))
    metadata = meta["metadata"]
    current = metadata.get("current-snapshot-id")
    snapshot = next((s for s in metadata.get("snapshots", []) if s["snapshot-id"] == current), {})
    return {"table_uuid": metadata["table-uuid"], "location": metadata["location"],
            "metadata_location": meta.get("metadata-location"), "format_version": metadata.get("format-version"),
            "snapshot_count": len(metadata.get("snapshots", [])), "current_snapshot_id": current,
            "current_snapshot_summary": snapshot.get("summary", {}),
            "current_snapshot_time": datetime.fromtimestamp(snapshot["timestamp-ms"] / 1000, timezone.utc).isoformat()
            if snapshot else None}


def minio_files(settings: Settings, location: str) -> dict:
    prefix = location.removeprefix(f"s3://{config.LAKE_BUCKET}/").rstrip("/") + "/"
    objects = list_objects(settings, config.LAKE_BUCKET, prefix)
    data = [o for o in objects if o["key"].endswith(".parquet")]
    metadata = [o for o in objects if "/metadata/" in o["key"]]
    return {"bucket": config.LAKE_BUCKET, "prefix": prefix, "data_files": len(data),
            "metadata_files": len(metadata), "example_data_file": data[-1]["key"] if data else None}


def flink_job(settings: Settings, job_id: str) -> dict:
    job = requests.get(f"{settings.flink_url}/jobs/{job_id}", timeout=10).json()
    checkpoints = requests.get(f"{settings.flink_url}/jobs/{job_id}/checkpoints", timeout=10).json()
    latest = (checkpoints.get("latest") or {}).get("completed") or {}
    return {"job_id": job_id, "name": job.get("name"), "state": job.get("state"),
            "checkpoints": checkpoints.get("counts"), "latest_checkpoint_id": latest.get("id"),
            "latest_checkpoint_path": latest.get("external_path")}


def main(argv: list[str]) -> int:
    resend = "--resend" in argv
    settings = load_settings()
    report: dict = {"step": "stage2_single_event_e2e", "started_at": datetime.now(timezone.utc).isoformat()}

    pipeline = start_raw_pipeline(settings)
    report["pipeline"] = pipeline
    event = json.loads(EVENT_FILE.read_text(encoding="utf-8"))

    already = []
    if table_exists(settings):
        already = doris_rows(settings, f"SELECT kafka_partition, kafka_offset FROM {DORIS_TABLE} "
                                       "WHERE event_id = %s ORDER BY kafka_offset", (event["event_id"],))
    if already and not resend:
        partition, offset = already[0]["kafka_partition"], already[0]["kafka_offset"]
        report["kafka"] = {"status": "not_resent_already_in_raw_table", "topic": config.TOPIC_EVENTS,
                           "partition": partition, "offset": offset, "copies_in_raw": len(already)}
    else:
        delivery = publish([event])[0]
        partition, offset = delivery["partition"], delivery["offset"]
        report["kafka"] = {"status": "published", **delivery}

    row, seconds = wait_for_row(settings, partition, offset)
    report["doris"] = {"query_user": settings.doris_cube_user,
                       "sql": f"SELECT ... FROM {DORIS_TABLE} WHERE kafka_partition = {partition} AND kafka_offset = {offset}",
                       "row": row, "seconds_until_visible": seconds}
    report["iceberg"] = iceberg_table(settings)
    report["minio"] = minio_files(settings, report["iceberg"]["location"])
    report["flink"] = flink_job(settings, pipeline["job_id"])
    count = doris_rows(settings, f"SELECT COUNT(*) AS n, COUNT(DISTINCT event_id) AS distinct_events FROM {DORIS_TABLE}")[0]
    report["raw_table_totals"] = count

    checks = {
        "same_event_id_in_doris": row["event_id"] == event["event_id"],
        "same_key": row["kafka_key"] == f"{event['team_id']}:{event['service_id']}",
        "flink_job_running": report["flink"]["state"] == "RUNNING",
        "iceberg_has_snapshot": report["iceberg"]["current_snapshot_id"] is not None,
        "minio_has_data_files": report["minio"]["data_files"] > 0,
    }
    report["checks"] = checks
    report["all_ok"] = all(checks.values())
    report["finished_at"] = datetime.now(timezone.utc).isoformat()

    config.EVIDENCE_DIR.mkdir(exist_ok=True)
    # Keep the first-send evidence; a re-run that sends nothing gets its own file.
    name = "stage2_e2e.json" if report["kafka"]["status"] == "published" else "stage2_e2e_rerun.json"
    out = config.EVIDENCE_DIR / name
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    print(json.dumps(report, ensure_ascii=False, indent=2, default=str))
    print(f"\nall_ok={report['all_ok']}  ->  {out.relative_to(config.ROOT)}")
    return 0 if report["all_ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
