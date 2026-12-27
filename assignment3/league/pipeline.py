"""Start the Flink streaming job Kafka -> Iceberg (raw service events).

* Iceberg catalog `lake` -> Polaris, as principal flink_writer (from .env).
  S3 access uses the MinIO credentials already in the Flink containers, so no
  storage secret appears in SQL text.
* Idempotent: if a job with the same name is RUNNING it is reused, never
  submitted twice (two jobs would write every record twice).
* Checkpoints every 10 s (EXACTLY_ONCE); Iceberg commits a snapshot per
  checkpoint, and Kafka offsets are committed with it.

Usage: uv run python -m league.pipeline
"""
from __future__ import annotations

import json
import os
import time

import requests

from league import config
from league.config import Settings, load_settings
from league.flink_gateway import SQLGateway

RAW_JOB_NAME = "a3-raw-service-events"
RAW_SQL_FILE = config.ROOT / "flink" / "raw_events.sql"


def _q(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def catalog_sql() -> str:
    credential = f"{os.environ['A3_POLARIS_FLINK_CLIENT_ID']}:{os.environ['A3_POLARIS_FLINK_CLIENT_SECRET']}"
    return f"""CREATE CATALOG lake WITH (
 'type'='iceberg', 'catalog-type'='rest',
 'uri'='http://polaris:8181/api/catalog', 'warehouse'='{config.POLARIS_CATALOG}',
 'credential'={_q(credential)}, 'scope'='PRINCIPAL_ROLE:ALL',
 'oauth2-server-uri'='http://polaris:8181/api/catalog/v1/oauth/tokens',
 'header.Polaris-Realm'='{config.POLARIS_REALM}',
 'io-impl'='org.apache.iceberg.aws.s3.S3FileIO',
 's3.endpoint'='http://minio:9000', 's3.path-style-access'='true',
 'client.region'='us-east-1', 'cache-enabled'='false'
)"""


def sql_statements(path=RAW_SQL_FILE, text: str | None = None) -> list[str]:
    """Split on lines that contain only ';' and drop full-line comments."""
    text = path.read_text(encoding="utf-8") if text is None else text
    chunks = []
    for chunk in text.split("\n;\n"):
        lines = [line for line in chunk.splitlines() if not line.lstrip().startswith("--")]
        statement = "\n".join(lines).strip().rstrip(";").strip()
        if statement:
            chunks.append(statement)
    return chunks


def session_properties(job_name: str) -> dict[str, str]:
    return {
        "execution.runtime-mode": "streaming",
        "pipeline.name": job_name,
        "parallelism.default": "1",
        "table.dml-sync": "false",
        "table.local-time-zone": "UTC",
        "execution.checkpointing.interval": "10s",
        "execution.checkpointing.mode": "EXACTLY_ONCE",
    }


def running_job(settings: Settings, name: str) -> dict | None:
    jobs = requests.get(settings.flink_url + "/jobs/overview", timeout=10).json().get("jobs", [])
    running = [j for j in jobs if j["name"] == name and j["state"] in {"RUNNING", "CREATED", "INITIALIZING", "RESTARTING"}]
    if len(running) > 1:
        raise RuntimeError(f"{len(running)} jobs named {name} are active - cancel the extra ones first")
    return running[0] if running else None


def cancel_job(settings: Settings, job_id: str, timeout: float = 60) -> str:
    requests.patch(f"{settings.flink_url}/jobs/{job_id}?mode=cancel", timeout=10).raise_for_status()
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        state = requests.get(f"{settings.flink_url}/jobs/{job_id}", timeout=10).json().get("state")
        if state in {"CANCELED", "FAILED", "FINISHED"}:
            return state
        time.sleep(1)
    raise TimeoutError(f"Job {job_id} was not canceled in {timeout}s")


def stop_with_savepoint(settings: Settings, job_id: str, timeout: float = 120) -> str:
    """Stop a job after a final savepoint; return the savepoint path.

    The path is inside the flink-state volume, so it survives recreating the
    Flink containers. Resume with start_streaming_job(..., restore_path=path).
    """
    trigger = requests.post(f"{settings.flink_url}/jobs/{job_id}/stop", json={"drain": False}, timeout=10)
    trigger.raise_for_status()
    request_id = trigger.json()["request-id"]
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        body = requests.get(f"{settings.flink_url}/jobs/{job_id}/savepoints/{request_id}", timeout=10).json()
        if body.get("status", {}).get("id") == "COMPLETED":
            op = body.get("operation", {})
            if "failure-cause" in op:
                raise RuntimeError(f"savepoint failed: {json.dumps(op)[:1500]}")
            return op["location"]
        time.sleep(1)
    raise TimeoutError(f"savepoint of {job_id} not done in {timeout}s")


def free_slots(settings: Settings) -> int:
    return int(requests.get(settings.flink_url + "/overview", timeout=10).json().get("slots-available", 0))


def wait_running(settings: Settings, job_id: str, timeout: float = 120) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        state = requests.get(f"{settings.flink_url}/jobs/{job_id}", timeout=10).json().get("state")
        if state == "RUNNING":
            return state
        if state in {"FAILED", "CANCELED", "FINISHED"}:
            exceptions = requests.get(f"{settings.flink_url}/jobs/{job_id}/exceptions", timeout=10).json()
            raise RuntimeError(f"Job {job_id} is {state}: {json.dumps(exceptions)[:2000]}")
        time.sleep(1)
    raise TimeoutError(f"Job {job_id} did not reach RUNNING")


def start_streaming_job(settings: Settings, job_name: str, statements: list[str],
                        restore_path: str | None = None) -> dict:
    """Run setup statements, submit the last one (INSERT / STATEMENT SET).

    Idempotent by job name: a RUNNING job with the same name is reused.
    restore_path: a savepoint/checkpoint to resume from (state + Kafka offsets).
    """
    existing = running_job(settings, job_name)
    if existing:
        return {"job_name": job_name, "job_id": existing["jid"], "state": existing["state"], "status": "already_running"}
    with SQLGateway(settings.flink_gateway_url) as gateway:
        properties = session_properties(job_name)
        if restore_path:
            properties["execution.state-recovery.path"] = restore_path
        gateway.open(job_name, properties)
        gateway.execute(catalog_sql())
        gateway.execute(f"CREATE DATABASE IF NOT EXISTS lake.{config.LAKE_NAMESPACE}")
        for statement in statements[:-1]:
            gateway.execute(statement)
        job_id = gateway.execute(statements[-1])["job_id"]
    if not job_id:
        raise RuntimeError(f"{job_name}: the final statement returned no Flink job id")
    state = wait_running(settings, job_id)
    return {"job_name": job_name, "job_id": job_id, "state": state, "status": "submitted",
            "restored_from": restore_path,
            "flink_ui": f"{settings.flink_url}/#/job/running/{job_id}/overview"}


def start_raw_pipeline(settings: Settings | None = None, restore_path: str | None = None) -> dict:
    settings = settings or load_settings()
    result = start_streaming_job(settings, RAW_JOB_NAME, sql_statements(), restore_path)
    result.update({"table": f"{config.POLARIS_CATALOG}.{config.LAKE_NAMESPACE}.service_events_raw",
                   "source_topic": config.TOPIC_EVENTS})
    return result


def main(argv: list[str]) -> int:
    """--restore <savepoint path> resumes the raw job from a savepoint."""
    restore = argv[argv.index("--restore") + 1] if "--restore" in argv else None
    print(json.dumps(start_raw_pipeline(restore_path=restore), indent=2))
    return 0


if __name__ == "__main__":
    import sys
    raise SystemExit(main(sys.argv[1:]))
