"""Part C unit tests: result consumer store + evidence snapshot.

These tests feed hand-made Kafka-like deliveries into ResultStore (no broker needed).
The live replay test against real Kafka runs inside the notebook (section 17).

Run:  .venv/bin/python -m pytest -q tests
"""

from __future__ import annotations

import copy
import json
import os
import stat
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


@pytest.fixture()
def env(tmp_path, monkeypatch):
    monkeypatch.setenv("SHOPIL_OUTPUT_DIR", str(tmp_path / "Output"))
    for mod in ["shopil_flink", "result_store", "snapshot", "batch_context"]:
        sys.modules.pop(mod, None)
    import result_store
    import snapshot
    store = result_store.ResultStore(tmp_path / "results.sqlite")
    yield result_store, snapshot, store
    store.close()


RUN = "test_run"
TOPIC_1M = "shopil_test_metrics_1m"
TOPIC_5M = "shopil_test_metrics_5m"


def m1(product_id=5, start="2026-01-15 10:00:00", end="2026-01-15 10:01:00", amount=10000, reviews=5, neg=4, avg=2.2):
    return {"result_type": "metrics_1m", "window_start": start, "window_end": end, "window_size_seconds": 60,
            "product_id": product_id, "order_count": 1, "order_amount_cents": amount, "review_count": reviews,
            "negative_review_count": neg, "avg_rating": avg, "negative_review_pct": 80.0 if reviews else None}


def test_identical_replay_at_new_offset_does_not_change_sums(env):
    rs, _, store = env
    assert store.apply_result(RUN, "metrics_1m", m1(), TOPIC_1M, 0, 0) == "inserted"
    # Same result delivered again by an at-least-once sink, at a NEW offset.
    assert store.apply_result(RUN, "metrics_1m", m1(), TOPIC_1M, 0, 7) == "duplicate"
    rows = store.con.execute("SELECT * FROM stream_results").fetchall()
    assert len(rows) == 1
    assert rows[0]["order_amount_cents"] == 10000
    assert rows[0]["delivery_count"] == 2 and rows[0]["first_offset"] == 0 and rows[0]["last_offset"] == 7
    total = store.con.execute("SELECT SUM(order_amount_cents) FROM stream_results").fetchone()[0]
    assert total == 10000
    assert store.next_offset(RUN, TOPIC_1M, 0) == 8


def test_conflicting_values_for_same_key_are_flagged(env):
    _, _, store = env
    store.apply_result(RUN, "metrics_1m", m1(amount=10000), TOPIC_1M, 0, 0)
    assert store.apply_result(RUN, "metrics_1m", m1(amount=99999), TOPIC_1M, 0, 1) == "conflict"
    stored = store.con.execute("SELECT order_amount_cents FROM stream_results").fetchone()[0]
    assert stored == 10000  # the stored row is left untouched
    conflicts = store.conflicts(RUN)
    assert len(conflicts) == 1 and json.loads(conflicts[0]["incoming_json"])["order_amount_cents"] == 99999
    assert store.summary(RUN)["conflicts"] == 1


def test_row_and_offset_are_one_transaction(env):
    _, _, store = env
    broken = m1()
    del broken["product_id"]
    with pytest.raises(Exception):
        store.apply_result(RUN, "metrics_1m", broken, TOPIC_1M, 0, 0)
    assert store.next_offset(RUN, TOPIC_1M, 0) == 0  # offset not advanced without the row
    assert store.con.execute("SELECT COUNT(*) FROM stream_results").fetchone()[0] == 0


def test_resume_from_stored_offset_after_restart(env, tmp_path):
    rs, _, store = env
    store.apply_result(RUN, "metrics_1m", m1(product_id=5), TOPIC_1M, 0, 0)
    store.apply_result(RUN, "metrics_1m", m1(product_id=6, amount=10000, reviews=0, neg=0, avg=None), TOPIC_1M, 0, 1)
    store.close()
    reopened = rs.ResultStore(tmp_path / "results.sqlite")  # a "restarted" consumer
    assert reopened.next_offset(RUN, TOPIC_1M, 0) == 2
    # Offsets below next_offset were already applied and are skipped, not double counted.
    assert reopened.apply_result(RUN, "metrics_1m", m1(product_id=5), TOPIC_1M, 0, 0) == "skipped"
    assert reopened.con.execute("SELECT SUM(delivery_count) FROM stream_results").fetchone()[0] == 2
    # Offsets are kept separately per run / topic / partition.
    assert reopened.next_offset("another_run", TOPIC_1M, 0) == 0
    reopened.close()


def _manifest():
    return {"run_id": RUN, "phases": {}, "verified": {}}


def test_snapshot_availability_never_turns_missing_into_zero(env):
    _, snap, store = env
    store.apply_result(RUN, "metrics_1m", m1(), TOPIC_1M, 0, 0)
    info = snap.create_snapshot(store, _manifest(), "אילו מוצרים דורשים בדיקה בדקה הראשונה?",
                                "2026-01-15T10:00:00.000Z", "2026-01-15T10:01:00.000Z", label="T1")
    data = snap.load_snapshot(info["snapshot_id"], store)
    status = {(a["result_type"], a["product_id"]): a["status"] for a in data["availability"]}
    assert status[("metrics_1m", 5)] == "final"
    assert status[("metrics_1m", 6)] == "no_final_result"   # absent row is NOT zero
    assert status[("metrics_5m", 5)] == "no_final_result"
    assert all("order_amount_cents" not in a for a in data["availability"])
    # No 5-minute result yet -> the reconciliation report is not available.
    assert data["reconciliation"][0]["status"] == "not_available"
    assert data["identity"]["run_id"] == RUN and data["identity"]["batch_version"]["duckdb_sha256"]
    assert "RES-metrics_1m-20260115T1000-1001-p5" in snap.all_evidence_ids(data)


def test_snapshot_is_immutable_and_tamper_evident(env):
    _, snap, store = env
    store.apply_result(RUN, "metrics_1m", m1(), TOPIC_1M, 0, 0)
    info = snap.create_snapshot(store, _manifest(), "q", "2026-01-15T10:00:00.000Z", "2026-01-15T10:01:00.000Z")
    path = Path(info["path"])
    assert not os.stat(path).st_mode & stat.S_IWUSR  # read-only on disk
    # New results arriving later do not change an existing snapshot.
    store.apply_result(RUN, "metrics_1m", m1(product_id=7, amount=6000, reviews=0, neg=0, avg=None), TOPIC_1M, 0, 1)
    assert len(snap.load_snapshot(info["snapshot_id"], store)["stream_results"]) == 1
    os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)
    data = json.loads(path.read_text(encoding="utf-8"))
    data["stream_results"][0]["order_amount_cents"] = 1
    path.write_text(json.dumps(data), encoding="utf-8")
    with pytest.raises(RuntimeError):
        snap.load_snapshot(info["snapshot_id"], store)


def test_reconciliation_is_sql_over_observed_results(env):
    _, snap, store = env
    # closed minutes: product 7 -> 6000 + 5000; five minutes: 12000 (includes a late 1000)
    store.apply_result(RUN, "metrics_1m", m1(product_id=7, amount=6000, reviews=0, neg=0, avg=None), TOPIC_1M, 0, 0)
    store.apply_result(RUN, "metrics_1m", m1(product_id=7, start="2026-01-15 10:01:00", end="2026-01-15 10:02:00",
                                             amount=5000, reviews=0, neg=0, avg=None), TOPIC_1M, 0, 1)
    five = m1(product_id=7, end="2026-01-15 10:05:00", amount=12000, reviews=0, neg=0, avg=None)
    five.update(result_type="metrics_5m", window_size_seconds=300)
    store.apply_result(RUN, "metrics_5m", five, TOPIC_5M, 0, 0)
    info = snap.create_snapshot(store, _manifest(), "q", "2026-01-15T10:00:00.000Z", "2026-01-15T10:05:00.000Z")
    rec = snap.load_snapshot(info["snapshot_id"], store)["reconciliation"][0]
    assert rec["status"] == "available"
    assert rec["total"] == {"evidence_id": "REC-20260115T1000-1005-total", "closed_minutes_amount_cents": 11000,
                            "five_minute_amount_cents": 12000, "unit": "agorot", "diff_amount_cents": 1000}
