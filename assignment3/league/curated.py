"""Start the curated Flink jobs (validation, dedup, current state, rejects).

Two streaming jobs, one per topic:
  events       flink/curated_events.sql       bank.service.events      (stage 3a)
  evaluations  flink/curated_evaluations.sql  bank.service.evaluations (stage 4a)

The SQL files are templates: the ${...} key lists are filled from
data/hierarchy.json and the case pack, so a change in the hierarchy means
restarting the jobs (the hierarchy is fixed per league season; see README).

Usage: uv run python -m league.curated                      start both (idempotent)
       uv run python -m league.curated events               start one
       uv run python -m league.curated evaluations --reset  cancel the job, DROP its
                                                            tables, start again
                                                            (full replay from Kafka)
"""
from __future__ import annotations

import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path

from league import config, hierarchy
from league.config import Settings, load_settings
from league.flink_gateway import SQLGateway
from league.pipeline import cancel_job, catalog_sql, running_job, sql_statements, start_streaming_job


@dataclass(frozen=True)
class CuratedJob:
    name: str
    sql_file: Path
    source_topic: str
    tables: tuple[str, ...]


JOBS = {
    "events": CuratedJob("a3-curated-service-events", config.ROOT / "flink" / "curated_events.sql",
                         config.TOPIC_EVENTS,
                         ("service_events", "service_current", "service_events_rejected", "event_id_quality")),
    "evaluations": CuratedJob("a3-curated-evaluations", config.ROOT / "flink" / "curated_evaluations.sql",
                              config.TOPIC_EVALUATIONS,
                              ("evaluation_history", "evaluation_versions", "evaluation_current",
                               "evaluations_rejected", "evaluation_message_quality")),
}

# Kept for stage 3a scripts.
CURATED_JOB_NAME = JOBS["events"].name
CURATED_TABLES = JOBS["events"].tables


def render_sql(job: str = "events", h: dict | None = None, cases: dict | None = None) -> str:
    h = h if h is not None else hierarchy.load()
    cases = cases if cases is not None else hierarchy.load_cases()
    keys = hierarchy.ownership_keys(h, cases)
    text = JOBS[job].sql_file.read_text(encoding="utf-8")
    for name, value in keys.items():
        text = text.replace("${" + name + "}", value)
    left = re.findall(r"\$\{[A-Z_]+\}", text)
    if left:
        raise ValueError(f"unfilled placeholders: {sorted(set(left))}")
    return text


def start_job(settings: Settings, job: str, restore_path: str | None = None) -> dict:
    spec = JOBS[job]
    result = start_streaming_job(settings, spec.name, sql_statements(text=render_sql(job)), restore_path)
    result.update({"tables": [f"{config.POLARIS_CATALOG}.{config.LAKE_NAMESPACE}.{t}" for t in spec.tables],
                   "source_topic": spec.source_topic, "reject_topic": config.TOPIC_REJECTED,
                   "consumer_group": spec.name})
    return result


def reset_job(settings: Settings, job: str) -> dict:
    """Cancel one curated job and drop its tables (raw + dimensions are kept)."""
    spec = JOBS[job]
    out: dict = {"job": spec.name, "canceled": None, "dropped": []}
    running = running_job(settings, spec.name)
    if running:
        out["canceled"] = {"job_id": running["jid"], "state": cancel_job(settings, running["jid"])}
    with SQLGateway(settings.flink_gateway_url) as gateway:
        gateway.open("a3-reset-curated", {"execution.runtime-mode": "batch"})
        gateway.execute(catalog_sql())
        for table in spec.tables:
            gateway.execute(f"DROP TABLE IF EXISTS lake.{config.LAKE_NAMESPACE}.{table}")
            out["dropped"].append(table)
    return out


# Stage 3a entry points (events job).
def start_curated_pipeline(settings: Settings | None = None) -> dict:
    return start_job(settings or load_settings(), "events")


def reset_curated(settings: Settings) -> dict:
    return reset_job(settings, "events")


def main(argv: list[str]) -> int:
    settings = load_settings()
    names = [a for a in argv if a in JOBS] or list(JOBS)
    report = {}
    for name in names:
        if "--reset" in argv:
            report[f"{name}_reset"] = reset_job(settings, name)
        report[name] = start_job(settings, name)
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
