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


def sql_statements(path=RAW_SQL_FILE) -> list[str]:
    """Split on lines that contain only ';' and drop full-line comments."""
    text = path.read_text(encoding="utf-8")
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


def start_raw_pipeline(settings: Settings | None = None) -> dict:
    settings = settings or load_settings()
    existing = running_job(settings, RAW_JOB_NAME)
    if existing:
        return {"job_name": RAW_JOB_NAME, "job_id": existing["jid"], "state": existing["state"], "status": "already_running"}
    statements = sql_statements()
    with SQLGateway(settings.flink_gateway_url) as gateway:
        gateway.open(RAW_JOB_NAME, session_properties(RAW_JOB_NAME))
        gateway.execute(catalog_sql())
        gateway.execute(f"CREATE DATABASE IF NOT EXISTS lake.{config.LAKE_NAMESPACE}")
        for statement in statements[:-1]:
            gateway.execute(statement)
        job_id = gateway.execute(statements[-1])["job_id"]  # the INSERT
    if not job_id:
        raise RuntimeError("The INSERT returned no Flink job id")
    state = wait_running(settings, job_id)
    return {"job_name": RAW_JOB_NAME, "job_id": job_id, "state": state, "status": "submitted",
            "table": f"{config.POLARIS_CATALOG}.{config.LAKE_NAMESPACE}.service_events_raw",
            "source_topic": config.TOPIC_EVENTS, "flink_ui": f"{settings.flink_url}/#/job/running/{job_id}/overview"}


def main() -> int:
    print(json.dumps(start_raw_pipeline(), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
