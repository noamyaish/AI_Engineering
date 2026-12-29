"""Load the dimension tables (hierarchy + case pack) into Iceberg via Flink.

One Flink *batch* job with INSERT OVERWRITE per table: a rerun replaces the
contents instead of appending, so loading twice never duplicates a branch or
a customer. The rows come from data/hierarchy.json and the case pack file;
they are validated before any SQL is sent.

Usage: uv run python -m league.dimensions
"""
from __future__ import annotations

import json

from league import config, hierarchy
from league.config import Settings, load_settings
from league.flink_gateway import SQLGateway
from league.pipeline import _q, catalog_sql, free_slots

DIM_JOB_NAME = "a3-load-dimensions"

# Column name -> Flink SQL type. Order = table column order.
DIM_SCHEMAS: dict[str, dict[str, str]] = {
    "dim_teams": {"team_id": "STRING", "team_name": "STRING", "league_member": "BOOLEAN", "is_demo": "BOOLEAN"},
    "dim_branches": {"branch_id": "STRING", "team_id": "STRING", "branch_name": "STRING", "manager_id": "STRING"},
    "dim_managers": {"manager_id": "STRING", "branch_id": "STRING", "team_id": "STRING", "manager_name": "STRING"},
    "dim_representatives": {"representative_id": "STRING", "manager_id": "STRING", "branch_id": "STRING",
                            "team_id": "STRING", "representative_name": "STRING"},
    "dim_customers": {"customer_id": "STRING", "branch_id": "STRING", "team_id": "STRING", "customer_name": "STRING"},
    "dim_cases": {"case_id": "STRING", "case_pack_id": "STRING", "round": "INT", "branch_slot": "STRING",
                  "customer_slot": "INT", "service_type": "STRING", "priority": "STRING",
                  "first_response_target_minutes": "INT", "title_he": "STRING", "success_criterion_he": "STRING"},
    "dim_case_assignments": {"team_id": "STRING", "case_id": "STRING", "round": "INT", "branch_id": "STRING",
                             "manager_id": "STRING", "representative_id": "STRING", "customer_id": "STRING"},
    "dim_evaluators": {"evaluator_id": "STRING", "team_id": "STRING", "evaluator_name": "STRING", "role": "STRING",
                       "official": "BOOLEAN"},
}


def _literal(value, sql_type: str) -> str:
    if value is None:
        return f"CAST(NULL AS {sql_type})"
    if sql_type == "BOOLEAN":
        return "TRUE" if value else "FALSE"
    if sql_type == "INT":
        return str(int(value))
    return _q(str(value))


def create_sql(table: str) -> str:
    cols = ",\n  ".join(f"`{c}` {t}" for c, t in DIM_SCHEMAS[table].items())
    return (f"CREATE TABLE IF NOT EXISTS lake.{config.LAKE_NAMESPACE}.{table} (\n  {cols}\n) WITH (\n"
            "  'format-version' = '2', 'write.format.default' = 'parquet')")


def insert_sql(table: str, rows: list[dict]) -> str:
    schema = DIM_SCHEMAS[table]
    if not rows:
        raise ValueError(f"{table}: no rows")
    for row in rows:
        if set(row) != set(schema):
            raise ValueError(f"{table}: row keys {sorted(row)} != schema {sorted(schema)}")
    values = ",\n  ".join(
        "(" + ", ".join(_literal(row[c], t) for c, t in schema.items()) + ")" for row in rows)
    cols = ", ".join(f"`{c}`" for c in schema)
    return f"INSERT OVERWRITE lake.{config.LAKE_NAMESPACE}.{table} ({cols})\nVALUES\n  {values}"


def load_dimensions(settings: Settings | None = None) -> dict:
    settings = settings or load_settings()
    rows = hierarchy.dimension_rows(hierarchy.load(), hierarchy.load_cases())
    if free_slots(settings) < 1:
        raise RuntimeError("No free Flink task slot for the batch load (streaming jobs use them all); "
                           "see taskmanager.numberOfTaskSlots in docker-compose.yml")
    with SQLGateway(settings.flink_gateway_url) as gateway:
        gateway.open(DIM_JOB_NAME, {
            "execution.runtime-mode": "batch",
            "pipeline.name": DIM_JOB_NAME,
            "parallelism.default": "1",
            "table.dml-sync": "true",  # wait until the batch job has committed
            "table.local-time-zone": "UTC",
        })
        gateway.execute(catalog_sql())
        gateway.execute(f"CREATE DATABASE IF NOT EXISTS lake.{config.LAKE_NAMESPACE}")
        for table in DIM_SCHEMAS:
            gateway.execute(create_sql(table))
        inserts = ";\n".join(insert_sql(t, rows[t]) for t in DIM_SCHEMAS)
        result = gateway.execute(f"EXECUTE STATEMENT SET BEGIN\n{inserts};\nEND", timeout=300)
    return {"job_name": DIM_JOB_NAME, "job_id": result.get("job_id"),
            "rows": {t: len(r) for t, r in rows.items()},
            "source": {"hierarchy": str(hierarchy.HIERARCHY_FILE.relative_to(config.ROOT)),
                       "cases": str(config.CASES_FILE.relative_to(config.ROOT))}}


def main() -> int:
    print(json.dumps(load_dimensions(), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
