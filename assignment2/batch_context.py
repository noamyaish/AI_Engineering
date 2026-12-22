"""Part A1 — continuity with assignment 1 (dlt + dbt + DuckDB).

The batch ETL is NOT rebuilt here. We open the existing warehouse read-only,
run a short health check on the tables the agents will use, and map the
stream product ids (contract ``known_products``) to the batch product catalog.

Run:  .venv/bin/python batch_context.py
Writes: Output/batch/batch_health_check.json, Output/batch/product_id_mapping.csv
"""

from __future__ import annotations

import csv
import hashlib
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

ROOT = Path(__file__).resolve().parent
DUCKDB_PATH = ROOT.parent / "etl-course-demo" / "warehouse.duckdb"
CONTRACT_PATH = ROOT / "input" / "shopil_contract.json"
OUTPUT = Path(os.environ.get("SHOPIL_OUTPUT_DIR", ROOT / "Output")) / "batch"

# Units differ between sources and must never be mixed (assignment part C3).
BATCH_REVENUE_UNIT = "ILS (paid orders only, historical batch)"
STREAM_AMOUNT_UNIT = "agorot / cents (order events, no paid status, stream)"


def connect() -> duckdb.DuckDBPyConnection:
    if not DUCKDB_PATH.exists():
        raise FileNotFoundError(
            f"DuckDB של מטלה 1 לא נמצא: {DUCKDB_PATH}. הריצו קודם את ה-ETL של מטלה 1 (dlt + dbt build)."
        )
    return duckdb.connect(str(DUCKDB_PATH), read_only=True)


def batch_version(con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """Stable identity of the historical data: last successful dlt load + file hash."""
    load = con.execute(
        "select load_id, inserted_at from raw._dlt_loads where status = 0 order by inserted_at desc limit 1"
    ).fetchone()
    return {
        "duckdb_path": str(DUCKDB_PATH.relative_to(ROOT.parent)),
        "duckdb_sha256": hashlib.sha256(DUCKDB_PATH.read_bytes()).hexdigest(),
        "last_dlt_load_id": load[0] if load else None,
        "last_dlt_load_at": load[1].isoformat() if load else None,
    }


def health_check(con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """A short sanity check — not a re-run of the dbt tests."""
    q = lambda sql: con.execute(sql).fetchone()[0]  # noqa: E731
    counts = {
        t: q(f"select count(*) from {t}")
        for t in [
            "staging.stg_products",
            "staging.stg_reviews",
            "marts.fct_orders",
            "marts.mart_product_reviews",
        ]
    }
    checks = {
        "mart_one_row_per_product": q(
            "select count(*) = count(distinct product_id) from marts.mart_product_reviews"
        ),
        "mart_covers_all_products": q(
            "select (select count(*) from marts.mart_product_reviews) = (select count(*) from staging.stg_products)"
        ),
        "mart_no_null_keys": q("select count(*) = 0 from marts.mart_product_reviews where product_id is null"),
        "ratings_in_range_1_5": q("select count(*) = 0 from staging.stg_reviews where rating not between 1 and 5"),
        "no_negative_revenue": q("select count(*) = 0 from marts.mart_product_reviews where revenue < 0"),
        "review_count_matches_staging": q(
            "select (select sum(review_count) from marts.mart_product_reviews) = (select count(*) from staging.stg_reviews)"
        ),
    }
    return {"row_counts": counts, "checks": checks, "all_passed": all(checks.values())}


def product_mapping(con: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
    """Stream product_id -> batch catalog. Same integer id space in both sources."""
    contract = json.loads(CONTRACT_PATH.read_text(encoding="utf-8"))
    stream_ids = contract["sql_business_rules"]["known_products"]
    rows = con.execute(
        """
        select product_id, product_name, category, review_count, avg_rating,
               negative_reviews, paid_orders, revenue
        from marts.mart_product_reviews
        """
    ).fetchall()
    catalog = {r[0]: r for r in rows}
    out = []
    for pid in stream_ids:
        r = catalog.get(pid)
        out.append(
            {
                "stream_product_id": pid,
                "batch_product_id": r[0] if r else None,
                "status": "mapped" if r else "missing_in_batch",
                "product_name": r[1] if r else None,
                "category": r[2] if r else None,
                "hist_review_count": r[3] if r else None,
                "hist_avg_rating": float(r[4]) if r and r[4] is not None else None,
                "hist_negative_reviews": r[5] if r else None,
                "hist_paid_orders": r[6] if r else None,
                "hist_revenue_ils": float(r[7]) if r else None,
                "hist_revenue_unit": BATCH_REVENUE_UNIT,
            }
        )
    return out


def main() -> None:
    con = connect()
    try:
        version = batch_version(con)
        health = health_check(con)
        mapping = product_mapping(con)
    finally:
        con.close()

    OUTPUT.mkdir(parents=True, exist_ok=True)
    report = {
        "checked_at_utc": datetime.now(timezone.utc).isoformat(),
        "batch_version": version,
        **health,
        "product_mapping_summary": {
            "stream_products": [m["stream_product_id"] for m in mapping],
            "all_mapped": all(m["status"] == "mapped" for m in mapping),
            "id_rule": "stream product_id == batch product_id (same integer key, stg_products)",
        },
        "units": {"batch_revenue": BATCH_REVENUE_UNIT, "stream_amount": STREAM_AMOUNT_UNIT},
    }
    (OUTPUT / "batch_health_check.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8"
    )
    with (OUTPUT / "product_id_mapping.csv").open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(mapping[0]))
        writer.writeheader()
        writer.writerows(mapping)

    print(json.dumps(report, ensure_ascii=False, indent=2, default=str))
    if not (health["all_passed"] and report["product_mapping_summary"]["all_mapped"]):
        raise SystemExit("בדיקת התקינות נכשלה — ראו Output/batch/batch_health_check.json")


if __name__ == "__main__":
    main()
