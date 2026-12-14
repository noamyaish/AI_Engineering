from __future__ import annotations

import json
import re
import sqlite3
import uuid
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

BASE_DIR = Path(__file__).resolve().parent.parent
DUCKDB_PATH = BASE_DIR / "etl-course-demo" / "warehouse.duckdb"
LAB_RUNS_DIR = BASE_DIR / "streaming-course-demo" / "lab_runs"


def ms_to_iso(ms: int | None) -> str | None:
    if ms is None:
        return None
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).isoformat()


def list_available_stream_dbs() -> list[str]:
    if not LAB_RUNS_DIR.exists():
        return []
    dbs = sorted(
        LAB_RUNS_DIR.rglob("*.db"),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    return [str(p.relative_to(BASE_DIR)) for p in dbs]


def default_stream_db() -> str:
    dbs = list_available_stream_dbs()
    for rel in dbs:
        if "live-" in rel or "fixture-" in rel:
            return rel
    return dbs[0] if dbs else ""


@dataclass(frozen=True)
class EvidencePack:
    snapshot_id: str
    captured_at_utc: str
    question: str
    batch_source_path: str
    stream_source_path: str
    source_tables: dict[str, list[str]]
    units_and_semantics: dict[str, str]
    time_ranges: dict[str, Any]
    product_ids: list[int]
    review_ids: list[int]
    cross_source_validation: dict[str, Any]
    batch_data: dict[str, Any]
    stream_data: dict[str, Any]

    def to_prompt_json(self) -> str:
        return json.dumps(asdict(self), ensure_ascii=False, indent=2, default=str)


def _query_batch(con: duckdb.DuckDBPyConnection, question: str) -> tuple[dict[str, Any], list[int], list[int], dict[str, Any]]:
    products = con.sql("""
        SELECT
            product_id,
            product_name,
            category,
            review_count,
            ROUND(avg_rating, 4) AS avg_rating,
            negative_reviews,
            paid_orders,
            CAST(revenue AS DOUBLE) AS paid_revenue_ils
        FROM marts.mart_product_reviews
        ORDER BY product_id
    """).fetchdf().to_dict(orient="records")

    # Convert NaN in avg_rating (products with 0 reviews) to None so missing vs 0 is explicit
    for row in products:
        if row["avg_rating"] != row["avg_rating"]:  # NaN check
            row["avg_rating"] = None

    order_summary = con.sql("""
        SELECT
            COUNT(*) AS total_valid_orders,
            COUNT(*) FILTER (WHERE status = 'paid') AS paid_orders,
            COUNT(*) FILTER (WHERE status != 'paid') AS non_paid_orders,
            ROUND(COALESCE(SUM(CASE WHEN status = 'paid' THEN CAST(amount AS DOUBLE) ELSE 0 END), 0), 2) AS paid_revenue_ils,
            CAST(MIN(order_date) AS VARCHAR) AS min_order_date,
            CAST(MAX(order_date) AS VARCHAR) AS max_order_date
        FROM marts.fct_orders
    """).fetchdf().to_dict(orient="records")[0]

    orders_by_status = con.sql("""
        SELECT
            status,
            COUNT(*) AS orders,
            ROUND(SUM(CAST(amount AS DOUBLE)), 2) AS amount_ils
        FROM marts.fct_orders
        GROUP BY status
        ORDER BY orders DESC
    """).fetchdf().to_dict(orient="records")

    daily_revenue = con.sql("""
        SELECT
            CAST(order_date AS VARCHAR) AS order_date,
            orders,
            CAST(revenue AS DOUBLE) AS paid_revenue_ils
        FROM marts.mart_daily_revenue
        ORDER BY order_date
    """).fetchdf().to_dict(orient="records")

    # Detect product ids ("מוצר 5", "product 5", "#5") or product names mentioned in the question
    catalog_ids = {int(p["product_id"]) for p in products}
    asked_ids = {int(m) for m in re.findall(r"(?:מוצר|מוצרים|product|#)\s*(\d+)", question, flags=re.IGNORECASE)}
    mentioned_pids = sorted(
        (asked_ids & catalog_ids)
        | {int(p["product_id"]) for p in products if p["product_name"] and p["product_name"].lower() in question.lower()}
    )
    missing_pids = sorted(asked_ids - catalog_ids)

    review_cols = """
            SELECT
                r.review_id,
                r.order_id,
                r.product_id,
                p.product_name,
                r.rating,
                r.review_text,
                CAST(r.created_at AS VARCHAR) AS created_at
            FROM staging.stg_reviews r
            LEFT JOIN staging.stg_products p ON r.product_id = p.product_id
    """
    if mentioned_pids:
        placeholders = ",".join("?" for _ in mentioned_pids)
        reviews = con.execute(
            review_cols + f" WHERE r.product_id IN ({placeholders}) ORDER BY r.created_at, r.review_id",
            mentioned_pids,
        ).fetchdf().to_dict(orient="records")
    else:
        # Default: clean negative reviews (rating <= 2), capped to keep the prompt small
        reviews = con.sql(
            review_cols + " WHERE r.rating <= 2 ORDER BY r.created_at, r.review_id LIMIT 25"
        ).fetchdf().to_dict(orient="records")

    review_stats = con.sql("""
        SELECT
            COUNT(*) AS clean_unique_reviews,
            COUNT(*) FILTER (WHERE rating <= 2) AS clean_negative_reviews,
            ROUND(AVG(rating), 4) AS overall_avg_rating,
            CAST(MIN(created_at) AS VARCHAR) AS min_review_created_at,
            CAST(MAX(created_at) AS VARCHAR) AS max_review_created_at
        FROM staging.stg_reviews
    """).fetchdf().to_dict(orient="records")[0]

    product_ids = [int(p["product_id"]) for p in products]
    review_ids = [int(r["review_id"]) for r in reviews]
    batch_time_range = {
        "orders_date_range": f"{order_summary['min_order_date']} to {order_summary['max_order_date']}",
        "reviews_created_range": f"{review_stats['min_review_created_at']} to {review_stats['max_review_created_at']}",
    }
    batch_payload = {
        "order_summary": order_summary,
        "orders_by_status": orders_by_status,
        "product_metrics": products,
        "daily_revenue": daily_revenue,
        "review_summary": review_stats,
        "clean_reviews_included": reviews,
        "clean_reviews_note": (
            f"Filtered for product_ids {mentioned_pids}"
            if mentioned_pids
            else f"Showing up to 25 clean negative reviews (rating <= 2) out of {review_stats['clean_unique_reviews']} total clean reviews"
        ),
        "requested_product_ids_not_in_catalog": missing_pids,
        "requested_product_ids_note": (
            "These product_ids were asked about but do not exist in staging.stg_products / marts.mart_product_reviews: "
            "the data is MISSING (not zero)."
            if missing_pids else "No unknown product_ids were requested."
        ),
    }
    batch_order_ids = [
        int(r[0])
        for r in con.sql("SELECT DISTINCT order_id FROM marts.fct_orders WHERE order_id IS NOT NULL").fetchall()
    ]
    batch_payload["_internal_order_ids"] = batch_order_ids
    return batch_payload, product_ids, review_ids, batch_time_range


def _query_stream(sqlite_path: Path) -> tuple[dict[str, Any], dict[str, Any]]:
    uri = f"file:{sqlite_path}?mode=ro"
    con = sqlite3.connect(uri, uri=True, isolation_level=None)
    con.row_factory = sqlite3.Row
    try:
        # Consistent point-in-time snapshot read alongside checkpoint
        con.execute("BEGIN")

        meta_row = con.execute("""
            SELECT checkpoint, max_event_time_ms, watermark_ms, finalized, config_json
            FROM stream_meta WHERE singleton = 1
        """).fetchone()

        meta = {
            "checkpoint": meta_row["checkpoint"] if meta_row else None,
            "max_event_time_ms": meta_row["max_event_time_ms"] if meta_row else None,
            "max_event_time_utc": ms_to_iso(meta_row["max_event_time_ms"]) if meta_row else None,
            "watermark_ms": meta_row["watermark_ms"] if meta_row else None,
            "watermark_utc": ms_to_iso(meta_row["watermark_ms"]) if meta_row else None,
            "finalized": bool(meta_row["finalized"]) if meta_row else False,
            "config": json.loads(meta_row["config_json"]) if (meta_row and meta_row["config_json"]) else {},
        }

        counters = {
            r["name"]: r["value"]
            for r in con.execute("SELECT name, value FROM counters ORDER BY name").fetchall()
        }

        closed_order_windows = []
        for r in con.execute("""
            SELECT window_start_ms, window_end_ms, orders, revenue_cents, emitted_at_watermark_ms, closure_reason
            FROM realtime_revenue ORDER BY window_start_ms
        """).fetchall():
            closed_order_windows.append({
                "window_status": "CLOSED (final)",
                "window_start_utc": ms_to_iso(r["window_start_ms"]),
                "window_end_utc": ms_to_iso(r["window_end_ms"]),
                "window_start_ms": r["window_start_ms"],
                "window_end_ms": r["window_end_ms"],
                "orders": r["orders"],
                "revenue_cents": r["revenue_cents"],
                "revenue_ils_equivalent": round(r["revenue_cents"] / 100.0, 2),
                "emitted_at_watermark_utc": ms_to_iso(r["emitted_at_watermark_ms"]),
                "closure_reason": r["closure_reason"],
            })

        open_order_windows = []
        for r in con.execute("""
            SELECT window_start_ms, orders, revenue_cents
            FROM order_state ORDER BY window_start_ms
        """).fetchall():
            open_order_windows.append({
                "window_status": "OPEN (provisional / not final)",
                "window_start_utc": ms_to_iso(r["window_start_ms"]),
                "window_start_ms": r["window_start_ms"],
                "orders": r["orders"],
                "revenue_cents": r["revenue_cents"],
                "revenue_ils_equivalent": round(r["revenue_cents"] / 100.0, 2),
            })

        closed_review_windows = []
        for r in con.execute("""
            SELECT window_start_ms, window_end_ms, product_id, reviews, negative_reviews, emitted_at_watermark_ms, closure_reason
            FROM review_windows ORDER BY window_start_ms, product_id
        """).fetchall():
            closed_review_windows.append({
                "window_status": "CLOSED (final)",
                "window_start_utc": ms_to_iso(r["window_start_ms"]),
                "window_end_utc": ms_to_iso(r["window_end_ms"]),
                "product_id": r["product_id"],
                "reviews": r["reviews"],
                "negative_reviews": r["negative_reviews"],
                "closure_reason": r["closure_reason"],
            })

        open_review_windows = []
        for r in con.execute("""
            SELECT window_start_ms, product_id, reviews, negative_reviews
            FROM review_state ORDER BY window_start_ms, product_id
        """).fetchall():
            open_review_windows.append({
                "window_status": "OPEN (provisional / not final)",
                "window_start_utc": ms_to_iso(r["window_start_ms"]),
                "product_id": r["product_id"],
                "reviews": r["reviews"],
                "negative_reviews": r["negative_reviews"],
            })

        alerts = []
        for r in con.execute("""
            SELECT product_id, window_start_ms, negative_reviews, trigger_event_id, emitted_at_watermark_ms
            FROM review_alerts ORDER BY window_start_ms, product_id
        """).fetchall():
            alerts.append({
                "product_id": r["product_id"],
                "window_start_utc": ms_to_iso(r["window_start_ms"]),
                "negative_reviews": r["negative_reviews"],
                "trigger_event_id": r["trigger_event_id"],
                "emitted_at_watermark_utc": ms_to_iso(r["emitted_at_watermark_ms"]),
            })

        late_summary = con.execute("""
            SELECT
                COUNT(*) AS total_late_events,
                COALESCE(SUM(CASE WHEN kind = 'order' THEN 1 ELSE 0 END), 0) AS late_orders,
                COALESCE(SUM(CASE WHEN kind = 'order' THEN amount_cents ELSE 0 END), 0) AS late_order_cents,
                COALESCE(SUM(CASE WHEN kind = 'review' THEN 1 ELSE 0 END), 0) AS late_reviews
            FROM late_events
        """).fetchone()

        dead_letter_count = con.execute("SELECT COUNT(*) FROM dead_letters").fetchone()[0]

        accepted_reviews = []
        for r in con.execute("""
            SELECT event_id, product_id, event_time_ms, rating, text
            FROM accepted_reviews ORDER BY event_time_ms LIMIT 25
        """).fetchall():
            accepted_reviews.append({
                "event_id": r["event_id"],
                "product_id": r["product_id"],
                "event_time_utc": ms_to_iso(r["event_time_ms"]),
                "rating": r["rating"],
                "text": r["text"],
            })

        stream_order_ids: set[int] = set()
        stream_event_product_ids: set[int] = set()
        for r in con.execute(
            "SELECT kind, payload_json FROM seen_events WHERE disposition = 'accepted'"
        ).fetchall():
            if not r["payload_json"]:
                continue
            try:
                payload = json.loads(r["payload_json"])
            except Exception:
                continue
            if payload.get("product_id") is not None:
                stream_event_product_ids.add(int(payload["product_id"]))
            if r["kind"] == "order" and payload.get("order_id") is not None:
                stream_order_ids.add(int(payload["order_id"]))

        con.execute("COMMIT")
    finally:
        con.close()

    closed_orders_total = sum(w["orders"] for w in closed_order_windows)
    closed_cents_total = sum(w["revenue_cents"] for w in closed_order_windows)
    open_orders_total = sum(w["orders"] for w in open_order_windows)
    open_cents_total = sum(w["revenue_cents"] for w in open_order_windows)

    all_starts = [w["window_start_utc"] for w in closed_order_windows] + [w["window_start_utc"] for w in open_order_windows]
    all_ends = [w["window_end_utc"] for w in closed_order_windows]
    stream_time_range = {
        "earliest_window_start_utc": min(all_starts) if all_starts else None,
        "latest_closed_window_end_utc": max(all_ends) if all_ends else None,
        "watermark_utc": meta["watermark_utc"],
    }

    all_stream_pids = sorted(
        stream_event_product_ids
        | {int(w["product_id"]) for w in closed_review_windows if w.get("product_id") is not None}
        | {int(w["product_id"]) for w in open_review_windows if w.get("product_id") is not None}
        | {int(a["product_id"]) for a in alerts if a.get("product_id") is not None}
    )

    stream_payload = {
        "_internal_order_ids": sorted(stream_order_ids),
        "_internal_product_ids": all_stream_pids,
        "stream_meta": meta,
        "counters": counters,
        "order_totals_breakdown": {
            "closed_windows_count": len(closed_order_windows),
            "closed_orders": closed_orders_total,
            "closed_revenue_cents": closed_cents_total,
            "closed_revenue_ils_equivalent": round(closed_cents_total / 100.0, 2),
            "open_windows_count": len(open_order_windows),
            "open_orders_provisional": open_orders_total,
            "open_revenue_cents_provisional": open_cents_total,
            "open_revenue_ils_equivalent_provisional": round(open_cents_total / 100.0, 2),
        },
        "closed_order_windows": closed_order_windows,
        "open_order_windows": open_order_windows,
        "closed_review_windows": closed_review_windows,
        "open_review_windows": open_review_windows,
        "review_alerts": alerts,
        "late_events_summary": dict(late_summary) if late_summary else {},
        "dead_letters_count": dead_letter_count,
        "accepted_reviews": accepted_reviews,
    }
    return stream_payload, stream_time_range


def build_evidence_pack(question: str, stream_db_rel_path: str | None = None) -> EvidencePack:
    captured_at = datetime.now(timezone.utc).isoformat()
    snapshot_id = f"snap-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"

    # 1. Batch snapshot (DuckDB)
    dcon = duckdb.connect(str(DUCKDB_PATH), read_only=True)
    try:
        batch_data, product_ids, review_ids, batch_time_range = _query_batch(dcon, question)
    finally:
        dcon.close()

    # 2. Streaming snapshot (SQLite)
    rel_db = stream_db_rel_path or default_stream_db()
    sqlite_path = (BASE_DIR / rel_db).resolve()
    if not sqlite_path.exists():
        raise FileNotFoundError(f"Stream DB not found: {sqlite_path}")

    stream_data, stream_time_range = _query_stream(sqlite_path)

    batch_oids = set(batch_data.pop("_internal_order_ids", []))
    stream_oids = set(stream_data.pop("_internal_order_ids", []))
    stream_pids = set(stream_data.pop("_internal_product_ids", []))
    batch_pids = set(product_ids)

    overlapping_oids = sorted(batch_oids & stream_oids)
    unmatched_stream_pids = sorted(stream_pids - batch_pids)
    matched_pids = sorted(batch_pids & stream_pids)

    cross_source_validation = {
        "product_id_alignment": {
            "join_key": "product_id",
            "batch_catalog_product_ids": sorted(batch_pids),
            "stream_observed_product_ids": sorted(stream_pids),
            "matched_product_ids": matched_pids,
            "unmatched_stream_product_ids": unmatched_stream_pids,
            "all_stream_products_valid_in_batch_catalog": len(unmatched_stream_pids) == 0,
            "note": "Join by product_id is key-valid, but Batch metrics (paid ILS) and Stream metrics (raw events / counts) must be displayed separately.",
        },
        "revenue_summation_gate": {
            "can_sum_batch_and_stream_revenue": False,
            "condition_1_non_overlap": {
                "passed": len(overlapping_oids) == 0,
                "overlapping_order_ids_count": len(overlapping_oids),
                "overlapping_order_ids_sample": overlapping_oids[:10],
                "batch_order_date_range": batch_time_range["orders_date_range"],
                "stream_window_start_utc": stream_time_range["earliest_window_start_utc"],
                "stream_watermark_utc": stream_time_range["watermark_utc"],
                "reason": "Disjoint time periods and 0 overlapping order_ids between DuckDB fct_orders and SQLite seen_events.",
            },
            "condition_2_identical_units": {
                "passed": False,
                "batch_unit": "ILS (שקלים, ₪)",
                "stream_unit": "agorot (אגורות, cents)",
            },
            "condition_3_identical_payment_semantics": {
                "passed": False,
                "batch_semantics": "Only orders with status = 'paid'",
                "stream_semantics": "All accepted raw order events (no payment status field exists in stream schema)",
            },
            "final_decision": "DO NOT SUM — although time ranges and order_ids do not overlap, units (ILS vs agorot) and payment semantics ('paid' vs all raw events) are NOT identical.",
        },
    }

    return EvidencePack(
        snapshot_id=snapshot_id,
        captured_at_utc=captured_at,
        question=question,
        batch_source_path=str(DUCKDB_PATH.relative_to(BASE_DIR)),
        stream_source_path=rel_db,
        source_tables={
            "batch_duckdb": [
                "marts.mart_product_reviews",
                "marts.fct_orders",
                "marts.mart_daily_revenue",
                "staging.stg_reviews",
                "staging.stg_products",
            ],
            "stream_sqlite": [
                "stream_meta",
                "counters",
                "realtime_revenue",
                "order_state",
                "review_windows",
                "review_state",
                "review_alerts",
                "late_events",
                "dead_letters",
                "accepted_reviews",
            ],
        },
        units_and_semantics={
            "batch_revenue": "ILS (שקלים חדשים, ₪) — ONLY orders with status = 'paid'. Quantity is already included in amount.",
            "stream_revenue": "agorot (אגורות, cents) — raw stream order events; stream schema has NO payment status field.",
            "cross_source_rule": "NEVER sum Batch revenue and Stream revenue into one combined total because units (ILS vs agorot), payment status semantics ('paid' vs all order events), and potential overlap differ. Present Batch and Stream metrics separately.",
            "missing_vs_zero": "review_count = 0 is a real zero count; avg_rating = null means missing/undefined average (no reviews exist for that product).",
            "stream_windows": "realtime_revenue and review_windows are CLOSED (final); order_state and review_state are OPEN (provisional, may still change).",
        },
        time_ranges={
            "batch": batch_time_range,
            "stream": stream_time_range,
        },
        product_ids=product_ids,
        review_ids=review_ids,
        cross_source_validation=cross_source_validation,
        batch_data=batch_data,
        stream_data=stream_data,
    )