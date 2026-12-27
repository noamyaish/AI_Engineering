"""Start the curated Flink job (validation, dedup, current state, rejects).

flink/curated_events.sql is a template: the ${...} ownership key lists are
filled from data/hierarchy.json and the case pack, so a change in the
hierarchy means restarting this job (the hierarchy is fixed per league
season; see README).

Usage: uv run python -m league.curated            start (idempotent)
       uv run python -m league.curated --reset    cancel the job and DROP the
                                                  curated tables, then start
                                                  again (full replay from Kafka)
"""
from __future__ import annotations

import json
import re
import sys

from league import config, hierarchy
from league.config import Settings, load_settings
from league.flink_gateway import SQLGateway
from league.pipeline import cancel_job, catalog_sql, running_job, sql_statements, start_streaming_job

CURATED_JOB_NAME = "a3-curated-service-events"
CURATED_SQL_FILE = config.ROOT / "flink" / "curated_events.sql"
CURATED_TABLES = ("service_events", "service_current", "service_events_rejected", "event_id_quality")


def render_sql(h: dict | None = None, cases: dict | None = None) -> str:
    h = h if h is not None else hierarchy.load()
    cases = cases if cases is not None else hierarchy.load_cases()
    keys = hierarchy.ownership_keys(h, cases)
    text = CURATED_SQL_FILE.read_text(encoding="utf-8")
    for name, value in keys.items():
        text = text.replace("${" + name + "}", value)
    left = re.findall(r"\$\{[A-Z_]+\}", text)
    if left:
        raise ValueError(f"unfilled placeholders: {sorted(set(left))}")
    return text


def start_curated_pipeline(settings: Settings | None = None) -> dict:
    settings = settings or load_settings()
    result = start_streaming_job(settings, CURATED_JOB_NAME, sql_statements(text=render_sql()))
    result.update({"tables": [f"{config.POLARIS_CATALOG}.{config.LAKE_NAMESPACE}.{t}" for t in CURATED_TABLES],
                   "reject_topic": config.TOPIC_REJECTED, "consumer_group": CURATED_JOB_NAME})
    return result


def reset_curated(settings: Settings) -> dict:
    """Cancel the curated job and drop its tables (raw + dimensions are kept)."""
    out: dict = {"canceled": None, "dropped": []}
    job = running_job(settings, CURATED_JOB_NAME)
    if job:
        out["canceled"] = {"job_id": job["jid"], "state": cancel_job(settings, job["jid"])}
    with SQLGateway(settings.flink_gateway_url) as gateway:
        gateway.open("a3-reset-curated", {"execution.runtime-mode": "batch"})
        gateway.execute(catalog_sql())
        for table in CURATED_TABLES:
            gateway.execute(f"DROP TABLE IF EXISTS lake.{config.LAKE_NAMESPACE}.{table}")
            out["dropped"].append(table)
    return out


def main(argv: list[str]) -> int:
    settings = load_settings()
    report = {}
    if "--reset" in argv:
        report["reset"] = reset_curated(settings)
    report["pipeline"] = start_curated_pipeline(settings)
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
