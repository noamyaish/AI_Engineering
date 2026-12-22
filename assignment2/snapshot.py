"""Part C2 — a fixed evidence snapshot per question, created BEFORE CrewAI runs.

All agents and all repair attempts of one question read the same immutable file.
The stream keeps moving (LATE, C) while the team works; the snapshot does not.

Contents (see the assignment table):
  identity        snapshot_id, question, time range, capture time, run_id, batch data version
  stream_results  rows actually read from Kafka into SQLite, with result type, product,
                  window, units and a stable evidence_id per row
  availability    final for an observed result, no_final_result otherwise - never "0"
  batch           mart_product_reviews rows, product details and clean review texts
  reconciliation  a defined SQL query over the results (closed minutes vs. five minutes),
                  only when the needed final results were observed, plus the LATE source
                  records actually read from Kafka and the documented B closure before them
  read_point      consumer next_offsets, read in the same SQLite read transaction as the rows
  runtime         Flink metrics with their own observation time (NOT part of that transaction)

The agents never compute these numbers and never read the reference/expectation file.
"""

from __future__ import annotations

import hashlib
import json
import os
import stat
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import duckdb

import batch_context
from result_store import ResultStore
from shopil_flink import OUTPUT, RESULT_TYPES, _iso_z, load_contract

UNITS = {
    "order_count": "count of valid unique order events (stream)",
    "order_amount_cents": "agorot (1/100 ILS); stream order events, no paid status",
    "review_count": "count of valid unique reviews (stream)",
    "negative_review_count": "count of valid reviews with rating <= 2 (stream)",
    "avg_rating": "stars 1-5, rounded to 2 decimals; NULL when review_count = 0",
    "negative_review_pct": "percent 0-100, rounded to 2 decimals; NULL when review_count = 0",
    "rank": "rank by order_amount_cents DESC then product_id ASC (1-minute windows, sold products only)",
    "hist_revenue": "ILS; historical PAID orders only (batch, assignment 1)",
    "hist_avg_rating": "stars 1-5 over all historical clean reviews (batch)",
}

SEMANTIC_RULES_HE = [
    "נתוני העבר הם הכנסות בשקלים מהזמנות ששולמו; בזרם יש סכומי אירועי הזמנה באגורות ללא מצב תשלום. מציגים בנפרד ואין לחבר.",
    "אין לחבר סכום של דקה לסכום חמש הדקות המכילות אותה. אין להסיק מגמה מהשוואת פרקי זמן שונים בלי נרמול והצדקה.",
    "היעדר ביקורות אינו מעיד על שביעות רצון. היעדר תוצאה סופית (no_final_result) אינו מעיד על אפס הזמנות או על דירוג כלשהו.",
    "התראה מחוץ לטווח הזמן שנשאל אינה הופכת מוצר לבעל עדיפות גבוהה. סכומים, Top-2 וחמש דקות הם הקשר בלבד - לא הוכחה לרווחיות, מלאי או סיבת תלונה.",
]

SNAPSHOT_INDEX = """
CREATE TABLE IF NOT EXISTS snapshots (
    snapshot_id     TEXT PRIMARY KEY,
    run_id          TEXT NOT NULL,
    label           TEXT,
    question        TEXT NOT NULL,
    range_start     TEXT NOT NULL,
    range_end       TEXT NOT NULL,
    captured_at_utc TEXT NOT NULL,
    path            TEXT NOT NULL,
    sha256          TEXT NOT NULL
);
"""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _dt(value: str) -> datetime:
    return datetime.fromisoformat(_iso_z(value).replace("Z", "+00:00"))


def _tag(value: str) -> str:
    """2026-01-15T10:00:00.000Z -> 20260115T1000"""
    return _dt(value).strftime("%Y%m%dT%H%M")


def result_evidence_id(result_type: str, window_start: str, window_end: str, product_id: int) -> str:
    return f"RES-{result_type}-{_tag(window_start)}-{_dt(window_end).strftime('%H%M')}-p{product_id}"


def _windows(range_start: datetime, range_end: datetime, size: int) -> list[tuple[datetime, datetime]]:
    """All tumbling windows of `size` seconds that overlap [range_start, range_end)."""
    epoch = int(range_start.timestamp())
    start = datetime.fromtimestamp(epoch - epoch % size, timezone.utc)
    out = []
    while start < range_end:
        out.append((start, start + timedelta(seconds=size)))
        start += timedelta(seconds=size)
    return out


# --------------------------------------------------------------------------- reconciliation SQL
RECONCILIATION_SQL = """
-- Defined query: closed one-minute windows vs. the five-minute window that contains them.
-- Computed in SQL over the results that were actually read from Kafka; agents do not compute it.
WITH minute AS (
    SELECT product_id,
           SUM(order_amount_cents)    AS minute_amount_cents,
           SUM(order_count)           AS minute_order_count,
           SUM(review_count)          AS minute_review_count,
           COUNT(*)                   AS closed_minute_rows
    FROM stream_results
    WHERE run_id = :run_id AND result_type = 'metrics_1m'
      AND window_start >= :w_start AND window_end <= :w_end
    GROUP BY product_id
),
five AS (
    SELECT product_id,
           order_amount_cents  AS five_amount_cents,
           order_count         AS five_order_count,
           review_count        AS five_review_count
    FROM stream_results
    WHERE run_id = :run_id AND result_type = 'metrics_5m'
      AND window_start = :w_start AND window_end = :w_end
),
products AS (SELECT product_id FROM minute UNION SELECT product_id FROM five)
SELECT p.product_id,
       COALESCE(m.minute_amount_cents, 0)                                   AS closed_minutes_amount_cents,
       f.five_amount_cents                                                  AS five_minute_amount_cents,
       f.five_amount_cents - COALESCE(m.minute_amount_cents, 0)             AS diff_amount_cents,
       COALESCE(m.minute_order_count, 0)                                    AS closed_minutes_order_count,
       f.five_order_count                                                   AS five_minute_order_count,
       COALESCE(m.minute_review_count, 0)                                   AS closed_minutes_review_count,
       f.five_review_count                                                  AS five_minute_review_count,
       COALESCE(m.closed_minute_rows, 0)                                    AS closed_minute_rows
FROM products p
LEFT JOIN minute m ON m.product_id = p.product_id
LEFT JOIN five   f ON f.product_id = p.product_id
ORDER BY p.product_id
"""


def _reconciliation(con, run_id: str, w_start: str, w_end: str, manifest: dict[str, Any]) -> dict[str, Any]:
    five_rows = con.execute(
        "SELECT COUNT(*) FROM stream_results WHERE run_id=? AND result_type='metrics_5m' AND window_start=? AND window_end=?",
        (run_id, w_start, w_end)).fetchone()[0]
    window_label = f"{_dt(w_start).strftime('%H:%M')}-{_dt(w_end).strftime('%H:%M')}"
    base = {"five_minute_window": {"window_start": w_start, "window_end": w_end},
            "sql": RECONCILIATION_SQL.strip()}
    if five_rows == 0:
        # Closing the 5-minute window implies every contained minute is closed too (same watermark).
        return {**base, "status": "not_available",
                "reason_he": f"חלון חמש הדקות {window_label} טרם נסגר או שתוצאתו טרם נצפתה; דוח ההתאמה זמין רק אחרי שנצפו התוצאות הסופיות הנחוצות."}
    rows = [dict(r) for r in con.execute(RECONCILIATION_SQL, {"run_id": run_id, "w_start": w_start, "w_end": w_end})]
    tag = f"{_tag(w_start)}-{_dt(w_end).strftime('%H%M')}"
    for r in rows:
        r["evidence_id"] = f"REC-{tag}-p{r['product_id']}"
        r["unit"] = "agorot"
    total = {
        "evidence_id": f"REC-{tag}-total",
        "closed_minutes_amount_cents": sum(r["closed_minutes_amount_cents"] for r in rows),
        "five_minute_amount_cents": sum(r["five_minute_amount_cents"] or 0 for r in rows),
        "unit": "agorot",
    }
    total["diff_amount_cents"] = total["five_minute_amount_cents"] - total["closed_minutes_amount_cents"]

    # LATE records actually read from the Kafka SOURCE topic (not from the CSV).
    late_ids = manifest.get("phases", {}).get("LATE", {}).get("event_ids", [])
    late_records = []
    if late_ids:
        marks = ",".join("?" * len(late_ids))
        for r in con.execute(
                f"""SELECT topic, partition, kafka_offset, event_id, kind, event_time, product_id, amount_cents,
                           rating, text, consumed_at_utc
                    FROM source_events WHERE run_id=? AND event_id IN ({marks}) ORDER BY kafka_offset""",
                (run_id, *late_ids)):
            rec = dict(r)
            rec["evidence_id"] = f"SRC-{rec['event_id']}-o{rec['kafka_offset']}"
            rec["event_time"] = _iso_z(rec["event_time"])
            rec["unit_amount"] = "agorot"
            late_records.append(rec)

    # Documentation: B was verified (first minute closed and observed) BEFORE LATE was sent.
    b = manifest.get("verified", {}).get("B", {})
    late_phase = manifest.get("phases", {}).get("LATE", {})
    closure = {
        "evidence_id": "DOC-B-closure-before-LATE",
        "first_minute_verified_at_utc": b.get("at_utc"),
        "first_minute_counts_at_verification": b.get("counts"),
        "late_sent_at_utc": late_phase.get("sent_at_utc"),
        "late_event_ids": late_ids,
        "b_verified_before_late_sent": bool(b.get("at_utc") and late_phase.get("sent_at_utc")
                                            and b["at_utc"] < late_phase["sent_at_utc"]),
    }
    return {**base, "status": "available", "by_product": rows, "total": total,
            "late_source_records": late_records, "b_closure_documentation": closure}


# --------------------------------------------------------------------------- batch context
def _batch(product_ids: list[int], reviews_per_product: int) -> dict[str, Any]:
    con = batch_context.connect()
    try:
        version = batch_context.batch_version(con)
        marks = ",".join("?" * len(product_ids))
        mart = []
        for r in con.execute(
                f"""SELECT m.product_id, m.product_name, m.category, p.list_price, m.review_count, m.avg_rating,
                           m.negative_reviews, m.paid_orders, m.revenue
                    FROM marts.mart_product_reviews m JOIN staging.stg_products p USING (product_id)
                    WHERE m.product_id IN ({marks}) ORDER BY m.product_id""", product_ids).fetchall():
            mart.append({"evidence_id": f"HIST-mart-p{r[0]}", "source": "duckdb marts.mart_product_reviews + staging.stg_products",
                         "product_id": r[0], "product_name": r[1], "category": r[2],
                         "list_price_ils": float(r[3]) if r[3] is not None else None,
                         "hist_review_count": r[4], "hist_avg_rating": round(float(r[5]), 2) if r[5] is not None else None,
                         "hist_negative_reviews": r[6], "hist_paid_orders": r[7],
                         "hist_revenue_ils": float(r[8]) if r[8] is not None else None,
                         "units": {"hist_revenue_ils": UNITS["hist_revenue"], "hist_avg_rating": UNITS["hist_avg_rating"]}})
        reviews = []
        for r in con.execute(
                f"""SELECT review_id, product_id, rating, review_text, created_at FROM (
                        SELECT *, ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY created_at DESC, review_id DESC) rn
                        FROM staging.stg_reviews WHERE product_id IN ({marks}))
                    WHERE rn <= ? ORDER BY product_id, created_at DESC""", [*product_ids, reviews_per_product]).fetchall():
            reviews.append({"evidence_id": f"HIST-review-{r[0]}", "source": "duckdb staging.stg_reviews (clean)",
                            "review_id": r[0], "product_id": r[1], "rating": r[2], "text": r[3],
                            "created_at": r[4].isoformat() if r[4] else None})
    finally:
        con.close()
    return {"batch_version": version, "products": mart, "recent_clean_reviews": reviews}


# --------------------------------------------------------------------------- create / load
def create_snapshot(store: ResultStore, manifest: dict[str, Any], question: str, range_start: str, range_end: str,
                    label: str = "S", reviews_per_product: int = 3,
                    runtime_metrics: dict[str, Any] | None = None) -> dict[str, Any]:
    """Freeze everything a question needs into one read-only JSON file."""
    run_id = manifest["run_id"]
    rs, re_ = _dt(range_start), _dt(range_end)
    r_start, r_end = _iso_z(range_start), _iso_z(range_end)
    captured_at = _now()
    snapshot_id = f"{label}-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"
    products = load_contract()["sql_business_rules"]["known_products"]

    con = store.con
    con.execute("BEGIN")  # one consistent read: rows + offsets + conflicts
    try:
        rows = [dict(r) for r in con.execute(
            """SELECT * FROM stream_results WHERE run_id=? AND window_start < ? AND window_end > ?
               ORDER BY result_type, window_start, product_id""", (run_id, r_end, r_start))]
        offsets = [dict(r) for r in con.execute(
            "SELECT topic, partition, next_offset, updated_at_utc FROM consumer_offsets WHERE run_id=? ORDER BY topic",
            (run_id,))]
        conflicts = con.execute("SELECT COUNT(*) FROM result_conflicts WHERE run_id=?", (run_id,)).fetchone()[0]
        five_windows = _windows(rs, re_, 300)
        reconciliation = [_reconciliation(con, run_id, _iso_z(ws.isoformat()), _iso_z(we.isoformat()), manifest)
                          for ws, we in five_windows]
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    if conflicts:
        raise RuntimeError(f"נמצאו {conflicts} ערכים סותרים לאותו מפתח - לא יוצרים צילום מנתונים פגומים.")

    stream_results = []
    for r in rows:
        item = {"evidence_id": result_evidence_id(r["result_type"], r["window_start"], r["window_end"], r["product_id"]),
                "source": "kafka -> sqlite (Flink SQL output)", "availability": "final",
                "result_type": r["result_type"], "product_id": r["product_id"],
                "window_start": r["window_start"], "window_end": r["window_end"],
                "window_size_seconds": r["window_size_seconds"]}
        for col in ["order_count", "order_amount_cents", "review_count", "negative_review_count", "avg_rating",
                    "negative_review_pct", "rank", "alert_type", "negative_review_threshold"]:
            if r[col] is not None or col in {"avg_rating", "negative_review_pct"}:
                if col in {"rank", "alert_type", "negative_review_threshold"} and r[col] is None:
                    continue
                item[col] = r[col]
        item["kafka"] = {"topic": r["first_topic"], "partition": r["first_partition"], "first_offset": r["first_offset"],
                         "delivery_count": r["delivery_count"]}
        stream_results.append(item)

    observed = {(r["result_type"], r["window_start"], r["window_end"], r["product_id"]) for r in rows}
    availability = []
    for family, size in [("metrics_1m", 60), ("metrics_5m", 300)]:
        for ws, we in _windows(rs, re_, size):
            s, e = _iso_z(ws.isoformat()), _iso_z(we.isoformat())
            for pid in products:
                final = (family, s, e, pid) in observed
                availability.append({
                    "evidence_id": f"AVL-{family}-{_tag(s)}-{we.strftime('%H%M')}-p{pid}",
                    "result_type": family, "window_start": s, "window_end": e, "product_id": pid,
                    "status": "final" if final else "no_final_result",
                    **({"result_evidence_id": result_evidence_id(family, s, e, pid)} if final else
                       {"note_he": "לא נצפתה תוצאה סופית: ייתכן שהחלון עדיין פתוח או שלא היו למוצר אירועים תקינים בו. "
                                   "אין לפרש זאת כאפס."}),
                })

    snapshot = {
        "identity": {
            "snapshot_id": snapshot_id, "label": label, "question": question,
            "time_range": {"start": r_start, "end": r_end, "convention": "[start, end) UTC"},
            "captured_at_utc": captured_at, "run_id": run_id,
        },
        "units": UNITS,
        "semantic_rules_he": SEMANTIC_RULES_HE,
        "stream_results": stream_results,
        "availability": availability,
        "batch": _batch(products, reviews_per_product),
        "reconciliation": reconciliation,
        "read_point": {"sqlite": str(store.path), "consumer_offsets": offsets,
                       "consistency": "rows and offsets read in one SQLite read transaction"},
        "runtime_metrics": {
            "note": "Flink REST metrics with their own observation time; NOT part of the SQLite transaction.",
            **(runtime_metrics or {}),
        },
    }
    snapshot["identity"]["batch_version"] = snapshot["batch"]["batch_version"]

    directory = OUTPUT / "snapshots" / run_id
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{snapshot_id}.json"
    payload = json.dumps(snapshot, ensure_ascii=False, indent=2, default=str) + "\n"
    path.write_text(payload, encoding="utf-8")
    os.chmod(path, stat.S_IRUSR | stat.S_IRGRP | stat.S_IROTH)  # read-only: the snapshot is immutable
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
    con.executescript(SNAPSHOT_INDEX)
    con.execute("INSERT INTO snapshots VALUES (?,?,?,?,?,?,?,?,?)",
                (snapshot_id, run_id, label, question, r_start, r_end, captured_at, str(path), digest))
    store.log(run_id, "snapshot_created", {"snapshot_id": snapshot_id, "sha256": digest, "rows": len(stream_results)})
    return {"snapshot_id": snapshot_id, "path": str(path), "sha256": digest, "rows": len(stream_results),
            "captured_at_utc": captured_at}


def load_snapshot(snapshot_id: str, store: ResultStore) -> dict[str, Any]:
    """Load a snapshot and verify it was not modified since creation."""
    store.con.executescript(SNAPSHOT_INDEX)
    row = store.con.execute("SELECT path, sha256 FROM snapshots WHERE snapshot_id=?", (snapshot_id,)).fetchone()
    if row is None:
        raise KeyError(f"snapshot_id לא קיים: {snapshot_id}")
    payload = Path(row["path"]).read_text(encoding="utf-8")
    if hashlib.sha256(payload.encode("utf-8")).hexdigest() != row["sha256"]:
        raise RuntimeError(f"הצילום {snapshot_id} שונה אחרי יצירתו - הקריאה נחסמה.")
    return json.loads(payload)


def all_evidence_ids(snapshot: dict[str, Any]) -> set[str]:
    ids = {r["evidence_id"] for r in snapshot["stream_results"]}
    ids |= {a["evidence_id"] for a in snapshot["availability"]}
    ids |= {p["evidence_id"] for p in snapshot["batch"]["products"]}
    ids |= {r["evidence_id"] for r in snapshot["batch"]["recent_clean_reviews"]}
    for rec in snapshot["reconciliation"]:
        if rec["status"] == "available":
            ids |= {r["evidence_id"] for r in rec["by_product"]}
            ids.add(rec["total"]["evidence_id"])
            ids |= {r["evidence_id"] for r in rec["late_source_records"]}
            ids.add(rec["b_closure_documentation"]["evidence_id"])
    return ids
