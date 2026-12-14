"""Part B + Part D streaming experiments — reproducible, fresh DBs per run.

Run from the repo root (uses the course StreamEngine unchanged):
    streaming-course-demo/.venv/bin/python submission/stream_experiments.py

Writes results to submission/results/stream/ (CSV + JSON + summary.md) and the
SQLite DBs to submission/results/stream/dbs/<run>/ (deleted and recreated each run).
All experiments use the SAME input in the SAME order (no sorting by event time).
"""
from __future__ import annotations

import asyncio
import csv
import json
import shutil
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "streaming-course-demo" / "src"))

from streaming_lab.engine import StreamEngine  # noqa: E402
from streaming_lab.events import Delivery, Event, T0, batch_truth, teaching_fixture  # noqa: E402
from streaming_lab.live import run_live  # noqa: E402
from streaming_lab.microbatch import run_microbatch  # noqa: E402
from streaming_lab.reporting import canonical_results  # noqa: E402

OUT = ROOT / "submission" / "results" / "stream"
DBS = OUT / "dbs"
BASE_CONFIG = {"window_seconds": 60, "grace_seconds": 10, "out_of_order_seconds": 0, "alert_threshold": 3}
checks: list[dict[str, Any]] = []


def fresh_db(name: str) -> Path:
    directory = DBS / name
    if directory.exists():
        shutil.rmtree(directory)
    directory.mkdir(parents=True)
    return directory / "stream.db"


def check(experiment: str, name: str, expected: Any, actual: Any) -> bool:
    ok = expected == actual
    checks.append({"experiment": experiment, "check": name, "expected": json.dumps(expected, ensure_ascii=False),
                   "actual": json.dumps(actual, ensure_ascii=False), "pass": ok})
    print(f"  {'PASS' if ok else 'FAIL'}  {name}: expected={expected} actual={actual}")
    return ok


def write_csv(name: str, rows: list[dict[str, Any]]) -> None:
    path = OUT / name
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    fields = list(dict.fromkeys(key for row in rows for key in row))
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            writer.writerow({k: json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v
                             for k, v in row.items()})


def run_fixture(name: str, data: list[Delivery], config: dict[str, int], finalize: bool = True) -> dict[str, Any]:
    with StreamEngine(fresh_db(name), **config) as engine:
        for item in data:
            engine.ingest(item.event, offset=item.offset)
        return engine.finalize_demo() if finalize else engine.snapshot()


# ---------------------------------------------------------------- Exp 1: record vs micro-batch
def exp_record_vs_batch() -> None:
    print("\n[Exp 1] record (run_live) vs micro-batch (run_microbatch) on the 17-delivery teaching input")
    data = teaching_fixture()
    progress: list[dict[str, Any]] = []

    def on_live(snap: dict[str, Any]) -> None:
        q = snap["queue"]
        progress.append({"mode": "record", "checkpoint": snap["checkpoint"], "produced": q["produced"],
                         "consumed": q["consumed"], "queue_depth": q["depth"],
                         "accepted_revenue_cents": snap["totals"]["revenue_cents"],
                         "watermark": snap["watermark"]})

    with StreamEngine(fresh_db("exp1-record"), **BASE_CONFIG) as engine:
        live = asyncio.run(run_live(engine, data, duration_s=None, interval_s=0.02, queue_maxsize=4,
                                    finalize=True, on_snapshot=on_live))
    with StreamEngine(fresh_db("exp1-microbatch"), **BASE_CONFIG) as engine:
        micro = asyncio.run(run_microbatch(engine, data, duration_s=None, interval_s=0.02, max_batch_size=4,
                                           max_wait_s=0.2, queue_maxsize=4, finalize=True))
    rows = []
    for mode, result in (("record", live), ("microbatch", micro)):
        rows.append({"mode": mode, "produced": result["produced"], "consumed": result["consumed"],
                     "batch_sizes": result.get("batch_sizes", "1 per record"),
                     "flush_counts": result.get("flush_counts", "-"),
                     "checkpoint": result["snapshot"]["checkpoint"],
                     "accepted_revenue_cents": result["snapshot"]["totals"]["revenue_cents"],
                     "late_order_cents": result["snapshot"]["totals"]["late_order_cents"]})
    write_csv("exp1_record_vs_batch.csv", rows)
    write_csv("exp1_live_progress.csv", progress)
    write_csv("exp1_microbatch_trace.csv", micro["batch_details"])
    check("exp1", "same canonical_results in both modes", True,
          canonical_results(live["snapshot"]) == canonical_results(micro["snapshot"]))
    check("exp1", "record: produced == consumed == 17", [17, 17], [live["produced"], live["consumed"]])
    check("exp1", "microbatch: produced == consumed == 17", [17, 17], [micro["produced"], micro["consumed"]])
    check("exp1", "microbatch: sum(batch_sizes) == consumed", micro["consumed"], sum(micro["batch_sizes"]))
    check("exp1", "checkpoint after all input", 16, micro["snapshot"]["checkpoint"])


# ---------------------------------------------------------------- Exp 2: max_size / max_wait / final_drain
def exp_flush_reasons() -> None:
    print("\n[Exp 2] three flush policies: max_size, max_wait, final_drain")
    data = teaching_fixture()
    scenarios = [
        # name, interval_s, max_batch_size, max_wait_s, expected dominant reason
        ("max_size", 0.01, 4, 5.0, "max_size"),
        ("max_wait", 0.25, 50, 0.1, "max_wait"),   # next record arrives AFTER the timer -> partial batch flushes alone
        ("final_drain", 0.01, 100, 30.0, "final_drain"),
    ]
    rows, traces = [], []
    for name, interval, size, wait, expected in scenarios:
        with StreamEngine(fresh_db(f"exp2-{name}"), **BASE_CONFIG) as engine:
            r = asyncio.run(run_microbatch(engine, data, duration_s=None, interval_s=interval,
                                           max_batch_size=size, max_wait_s=wait, queue_maxsize=8, finalize=True))
        dominant = max(r["flush_counts"], key=r["flush_counts"].get)
        rows.append({"scenario": name, "interval_s": interval, "max_batch_size": size, "max_wait_s": wait,
                     "produced": r["produced"], "consumed": r["consumed"], "batches": r["batches"],
                     "batch_sizes": r["batch_sizes"], "flush_counts": r["flush_counts"],
                     "sum_batch_sizes": sum(r["batch_sizes"]), "dominant_reason": dominant})
        traces += [{"scenario": name, **d} for d in r["batch_details"]]
        check("exp2", f"{name}: dominant flush reason", expected, dominant)
        check("exp2", f"{name}: sum(batch_sizes) == consumed == 17", [17, 17], [sum(r["batch_sizes"]), r["consumed"]])
        if name == "max_wait":
            check("exp2", "max_wait: partial batches (size < max) released by timer", True,
                  all(d["size"] < size for d in r["batch_details"] if d["flush_reason"] == "max_wait"))
    write_csv("exp2_flush_policies.csv", rows)
    write_csv("exp2_batch_trace.csv", traces)


# ---------------------------------------------------------------- Exp 3: windows, lateness, reconciliation
def exp_windows() -> None:
    print("\n[Exp 3] windows + late events + reconciliation vs batch truth (grace=10)")
    data = teaching_fixture()
    snap = run_fixture("exp3-windows", data, BASE_CONFIG)
    truth = batch_truth(data)
    write_csv("exp3_revenue_windows.csv", snap["revenue_windows"])
    write_csv("exp3_review_windows.csv", snap["review_windows"])
    write_csv("exp3_late_events.csv", snap["late_events"])
    write_csv("exp3_dead_letters.csv", snap["dead_letters"])
    write_csv("exp3_alerts.csv", snap["alerts"])
    accepted, late = snap["totals"]["revenue_cents"], snap["totals"]["late_order_cents"]
    recon = {"accepted_cents": accepted, "late_cents": late, "accepted_plus_late": accepted + late,
             "batch_truth_cents": truth["revenue_cents"], "batch_truth_orders": truth["orders"],
             "match": accepted + late == truth["revenue_cents"]}
    (OUT / "exp3_reconciliation.json").write_text(json.dumps(recon, indent=2), encoding="utf-8")
    check("exp3", "accepted revenue = 122.00 ILS", 12200, accepted)
    check("exp3", "late revenue = 13.00 ILS", 1300, late)
    check("exp3", "batch truth = 135.00 ILS", 13500, truth["revenue_cents"])
    check("exp3", "accepted + late == batch truth", True, recon["match"])
    first = snap["revenue_windows"][0]
    check("exp3", "manual: window [00:00,01:00) = order-a 1000 + order-c 1500", [2, 2500],
          [first["orders"], first["revenue_cents"]])
    second = next(w for w in snap["revenue_windows"] if w["window_start_ms"] - first["window_start_ms"] == 60_000)
    check("exp3", "manual: window [01:00,02:00) = order-b 2000 + order-d 3000", [2, 5000],
          [second["orders"], second["revenue_cents"]])
    # Edge case: order-boundary has event_time exactly 60s -> window [01:00,02:00) (start inclusive).
    # It arrives at offset 15, after order-f (135s) raised the watermark to 135s >= 120 + 10, so that
    # window is already closed -> the event is LATE, not added to the closed window.
    boundary = next((e for e in snap["late_events"] if e["event_id"] == "order-boundary"), None)
    check("exp3", "boundary: order-boundary @60s -> late for window starting 60s (watermark 135s >= 130s)",
          [60_000, 135_000], [boundary["window_start_ms"] - first["window_start_ms"],
                              boundary["watermark_ms"] - first["window_start_ms"]] if boundary else None)
    check("exp3", "late_events ids", ["order-late", "order-boundary"], [e["event_id"] for e in snap["late_events"]])
    check("exp3", "dead letter: offset 11 (bad-money, amount_cents=19.9)", [11],
          [d["source_offset"] for d in snap["dead_letters"]])
    neg = [w for w in snap["review_windows"] if w["product_id"] == 5 and w["negative_reviews"] >= 3]
    check("exp3", "product 5: exactly one alert", 1, len([a for a in snap["alerts"] if a["product_id"] == 5]))
    check("exp3", "product 5: 4th negative review counted in window", 4, neg[0]["negative_reviews"] if neg else None)


# ---------------------------------------------------------------- Exp 4: grace policy change
def exp_grace() -> None:
    print("\n[Exp 4] grace 0 vs 10 vs 120 on the same input (other params fixed)")
    data = teaching_fixture()
    rows = []
    for grace in (0, 10, 120):
        cfg = {**BASE_CONFIG, "grace_seconds": grace}
        live_snap = run_fixture(f"exp4-grace{grace}", data, cfg, finalize=False)
        final = run_fixture(f"exp4-grace{grace}-final", data, cfg, finalize=True)
        rows.append({
            "grace_seconds": grace,
            "late_events": len(final["late_events"]),
            "late_event_ids": [e["event_id"] for e in final["late_events"]],
            "late_order_cents": final["totals"]["late_order_cents"],
            "accepted_revenue_cents": final["totals"]["revenue_cents"],
            "windows_closed_by_watermark": len(live_snap["revenue_windows"]),
            "windows_still_open_before_finalize": len(live_snap["open_windows"]),
            "closed_windows": [(w["window_start"], w["emitted_at_watermark"], w["closure_reason"])
                               for w in final["revenue_windows"]],
            "final_watermark": final["watermark"],
        })
    write_csv("exp4_grace_comparison.csv", rows)
    by = {r["grace_seconds"]: r for r in rows}
    check("exp4", "larger grace never increases late events", True,
          by[0]["late_events"] >= by[10]["late_events"] >= by[120]["late_events"])
    check("exp4", "grace=120: no late events, everything accepted", [0, 13500],
          [by[120]["late_events"], by[120]["accepted_revenue_cents"]])
    check("exp4", "accepted + late constant across grace values", True,
          len({r["accepted_revenue_cents"] + r["late_order_cents"] for r in rows}) == 1)


# ---------------------------------------------------------------- Exp 5: duplicates + replay after restart
def exp_dedup_replay() -> None:
    print("\n[Exp 5] duplicate event_id at new offset + replay of committed offsets after reopen")
    data = teaching_fixture()
    path = fresh_db("exp5-dedup-replay")
    with StreamEngine(path, **BASE_CONFIG) as engine:
        for item in data[:5]:
            engine.ingest(item.event, offset=item.offset)
        before = engine.snapshot()["totals"]["revenue_cents"]
        dup = engine.ingest(data[5].event, offset=5)  # order-a again, new offset 5
        after = engine.snapshot()["totals"]["revenue_cents"]
        for item in data[6:]:
            engine.ingest(item.event, offset=item.offset)
        baseline = canonical_results(engine.snapshot())
    check("exp5", "duplicate event_id (order-a @offset 5) status", "duplicate", dup.get("status"))
    check("exp5", "duplicate does not increase revenue", before, after)
    # reopen the DB (new Python object) and replay every committed offset
    with StreamEngine(path, **BASE_CONFIG) as engine:
        replays = [engine.ingest(item.event, offset=item.offset) for item in data]
        replayed = canonical_results(engine.snapshot())
    check("exp5", "replay of committed offsets 0-16 after reopen -> all 'replayed'", True,
          all(r.get("status") == "replayed" for r in replays))
    check("exp5", "durable state unchanged after replay", True, replayed == baseline)
    write_csv("exp5_dedup_replay.csv", [
        {"step": "before duplicate (offsets 0-4)", "revenue_cents": before},
        {"step": "after order-a duplicate at offset 5", "revenue_cents": after, "status": dup.get("status")},
        {"step": "after reopen + replay offsets 0-16", "revenue_cents": replayed["totals"]["revenue_cents"],
         "checkpoint": replayed["checkpoint"], "state_equal_to_baseline": replayed == baseline},
    ])


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    exp_record_vs_batch()
    exp_flush_reasons()
    exp_windows()
    exp_grace()
    exp_dedup_replay()
    write_csv("checks.csv", checks)
    passed = sum(c["pass"] for c in checks)
    lines = ["# Streaming experiments — summary", "",
             f"Config: `{json.dumps(BASE_CONFIG)}` (grace varies only in exp4). Input: `teaching_fixture()` — 17 deliveries, source order.",
             f"T0 = `{T0.isoformat()}`", "", f"**{passed}/{len(checks)} checks passed**", "",
             "| experiment | check | expected | actual | pass |", "|---|---|---|---|---|"]
    lines += [f"| {c['experiment']} | {c['check']} | `{c['expected']}` | `{c['actual']}` | {'✅' if c['pass'] else '❌'} |"
              for c in checks]
    (OUT / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"\n{passed}/{len(checks)} checks passed -> {OUT.relative_to(ROOT)}")
    return 0 if passed == len(checks) else 1


if __name__ == "__main__":
    raise SystemExit(main())
