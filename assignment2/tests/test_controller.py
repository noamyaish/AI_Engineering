"""Part D/E controller tests with a MOCK attempt runner (labelled: no model is called).

The real Analyst -> Actor -> Critic run uses the model (shopil_crew.run_crew_attempt). These tests only
exercise the Python controller around it: the bounded 3-attempt loop, the documented error path, and the
deterministic checks (snapshot id, evidence ids, business rule, required tool calls).
The mock still calls the REAL tools on a real (small) snapshot, so the tool log is genuine.

Run:  .venv/bin/python -m pytest -q tests
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import shopil_crew as sc  # noqa: E402
from crew_tools import tools_for  # noqa: E402
from snapshot import SNAPSHOT_INDEX  # noqa: E402

SID = "S1-test-000000"
W0, W1 = "2026-01-15T10:00:00.000Z", "2026-01-15T10:01:00.000Z"


def _row(rt, pid, **kw):
    base = {"evidence_id": f"RES-{rt}-20260115T1000-1001-p{pid}", "source": "kafka -> sqlite (Flink SQL output)",
            "availability": "final", "result_type": rt, "product_id": pid, "window_start": W0, "window_end": W1,
            "window_size_seconds": 60}
    return base | kw


@pytest.fixture()
def snap_db(tmp_path):
    snapshot = {
        "identity": {"snapshot_id": SID, "label": "S1", "question": "אילו מוצרים דורשים בדיקה בדקה הראשונה ולמה?",
                     "time_range": {"start": W0, "end": W1, "convention": "[start, end) UTC"},
                     "captured_at_utc": "2026-12-22T00:00:00+00:00", "run_id": "test_run", "batch_version": {}},
        "units": {"order_amount_cents": "agorot", "hist_revenue": "ILS"},
        "semantic_rules_he": ["..."],
        "stream_results": [
            _row("metrics_1m", 5, order_amount_cents=10000, review_count=5, negative_review_count=4),
            _row("metrics_1m", 6, order_amount_cents=10000, review_count=0, negative_review_count=0),
            _row("alerts_1m", 5, negative_review_count=4, review_count=5, alert_type="negative_reviews",
                 negative_review_threshold=3)],
        "availability": [{"evidence_id": "AVL-metrics_5m-20260115T1000-1005-p5", "result_type": "metrics_5m",
                          "product_id": 5, "window_start": W0, "window_end": "2026-01-15T10:05:00.000Z",
                          "status": "no_final_result"}],
        "batch": {"batch_version": {}, "products": [{"evidence_id": "HIST-mart-p5", "product_id": 5}],
                  "recent_clean_reviews": []},
        "reconciliation": [{"status": "not_available"}],
    }
    path = tmp_path / f"{SID}.json"
    payload = json.dumps(snapshot, ensure_ascii=False)
    path.write_text(payload, encoding="utf-8")
    db = tmp_path / "results.sqlite"
    con = sqlite3.connect(db)
    con.executescript(SNAPSHOT_INDEX)
    con.execute("INSERT INTO snapshots VALUES (?,?,?,?,?,?,?,?,?)",
                (SID, "test_run", "S1", snapshot["identity"]["question"], W0, W1, "now", str(path),
                 hashlib.sha256(payload.encode()).hexdigest()))
    con.commit()
    con.close()
    return db, tmp_path / "agents"


GOOD_PLAN = {"snapshot_id": SID, "summary_he": "מוצר 5 דורש בדיקה.",
             "recommendations": [{"product_id": 5, "priority": "high", "action": "בדקו ביקורות",
                                  "rationale": "4 שליליות מתוך 5 ב-10:00-10:01",
                                  "evidence_ids": ["RES-alerts_1m-20260115T1000-1001-p5"], "still_missing": "סיבה"}]}
REPORT = {"snapshot_id": SID, "limitations": ["חמש הדקות טרם נסגרו"],
          "findings": [{"product_id": 5, "source": "stream", "window_start": W0, "window_end": W1,
                        "metric": "negative_review_count", "value": 4, "unit": "count",
                        "evidence_ids": ["RES-alerts_1m-20260115T1000-1001-p5"]}]}


def mock_runner(plan=GOOD_PLAN, accept=True, critic_reads=True, evaluation_ok=True, raise_exc=None, seen=None):
    """A labelled MOCK attempt: real tool calls, canned agent outputs."""

    def run(ctx: sc.AttemptContext) -> sc.AttemptResult:
        if seen is not None:
            seen.append({"attempt": ctx.attempt, "previous_plan": ctx.previous_plan, "feedback": ctx.feedback,
                         "snapshot_id": ctx.bound.snapshot_id})
        if raise_exc:
            raise raise_exc
        ev, pc = tools_for(ctx.bound, ctx.log, sc.ANALYST, "analysis_task")
        ev.run(snapshot_id=SID, result_type="alerts_1m")
        pc.run(snapshot_id=SID, product_ids=[5])
        if critic_reads:
            (cev,) = tools_for(ctx.bound, ctx.log, sc.CRITIC, "critique_task", which=("read_evidence",))
            ids = [e for r in plan["recommendations"] for e in r["evidence_ids"]]
            cev.run(snapshot_id=SID, evidence_ids=ids)
        evaluation = sc.Evaluation(is_acceptable=accept, feedback="ok" if accept else "10,000 agorot are 100 ILS")
        return sc.AttemptResult(sc.AnalystReport.model_validate(REPORT), sc.DecisionPlan.model_validate(plan),
                                evaluation if evaluation_ok else None, "MOCK")

    run.__name__ = "MOCK_attempt_runner"
    return run


def test_approved_on_first_attempt(snap_db):
    db, out = snap_db
    res = sc.run_request(db, SID, out_root=out, attempt_runner=mock_runner())
    assert res["status"] == "approved" and res["attempt_count"] == 1
    assert res["approved_plan"]["recommendations"][0]["product_id"] == 5
    assert res["evaluation"]["checked_evidence_ids"] == ["RES-alerts_1m-20260115T1000-1001-p5"]
    assert (Path(res["out_dir"]) / "tool_calls.jsonl").exists()


def test_three_rejections_give_no_approved_recommendation(snap_db):
    db, out = snap_db
    seen: list = []
    res = sc.run_request(db, SID, out_root=out, attempt_runner=mock_runner(accept=False, seen=seen))
    assert res["status"] == "no_approved_recommendation" and res["approved_plan"] is None
    assert res["attempt_count"] == 3 and [a["status"] for a in res["attempts"]] == ["rejected"] * 3
    # draft + feedback are carried to the next attempt, on the same snapshot
    assert seen[0]["previous_plan"] is None
    assert seen[1]["previous_plan"] == GOOD_PLAN and "100 ILS" in seen[1]["feedback"]
    assert {s["snapshot_id"] for s in seen} == {SID}


def test_unparsable_evaluation_ends_with_documented_error(snap_db):
    db, out = snap_db
    res = sc.run_request(db, SID, out_root=out, attempt_runner=mock_runner(evaluation_ok=False))
    assert res["status"] == "error" and res["approved_plan"] is None and res["attempt_count"] == 1
    assert res["attempts"][0]["error_type"] == "ValueError"


def test_model_error_ends_request_without_stale_answer(snap_db):
    db, out = snap_db
    res = sc.run_request(db, SID, out_root=out, attempt_runner=mock_runner(raise_exc=TimeoutError("LLM timeout")))
    assert res["status"] == "error" and res["approved_plan"] is None
    assert "LLM timeout" in res["attempts"][0]["error"]


def test_python_checks_override_an_accepting_critic(snap_db):
    db, out = snap_db
    bad = json.loads(json.dumps(GOOD_PLAN))
    bad["recommendations"].append({"product_id": 6, "priority": "high", "action": "x", "rationale": "y",
                                   "evidence_ids": ["RES-metrics_1m-20260115T1000-1001-p6", "RES-made-up"],
                                   "still_missing": "z"})
    res = sc.run_request(db, SID, out_root=out, attempt_runner=mock_runner(plan=bad))
    assert res["status"] == "no_approved_recommendation"
    problems = " ".join(res["attempts"][0]["python_checks"]["problems"])
    assert "unknown evidence_ids ['RES-made-up']" in problems and "Product 6 marked high" in problems


def test_critic_must_read_evidence_itself(snap_db):
    db, out = snap_db
    res = sc.run_request(db, SID, out_root=out, attempt_runner=mock_runner(critic_reads=False))
    assert res["status"] == "no_approved_recommendation"
    assert "Critic did not read evidence" in " ".join(res["attempts"][0]["python_checks"]["problems"])


def test_tool_refuses_other_snapshot(snap_db):
    db, _ = snap_db
    from crew_tools import BoundSnapshot, ToolCallLog
    log = ToolCallLog()
    (ev,) = tools_for(BoundSnapshot(db, SID), log, sc.ANALYST, "analysis_task", which=("read_evidence",))
    out = json.loads(ev.run(snapshot_id="S2-other", result_type="all"))
    assert "mismatch" in out["error"] and log.entries[0]["status"] == "rejected"


def test_product_with_alert_in_range_must_be_high(snap_db):
    db, out = snap_db
    low = json.loads(json.dumps(GOOD_PLAN))
    low["recommendations"][0]["priority"] = "follow_up"
    res = sc.run_request(db, SID, out_root=out, attempt_runner=mock_runner(plan=low))
    assert res["status"] == "no_approved_recommendation"
    assert "must be 'high'" in " ".join(res["attempts"][0]["python_checks"]["problems"])


def test_agorot_written_as_shekels_is_rejected(snap_db):
    db, out = snap_db
    wrong = json.loads(json.dumps(GOOD_PLAN))
    wrong["recommendations"][0]["evidence_ids"].append("RES-metrics_1m-20260115T1000-1001-p5")
    wrong["recommendations"][0]["rationale"] += " לצד הזמנה בסך 10,000 ש״ח"
    res = sc.run_request(db, SID, out_root=out, attempt_runner=mock_runner(plan=wrong))
    assert res["status"] == "no_approved_recommendation"
    assert "writes an agorot value as shekels" in " ".join(res["attempts"][0]["python_checks"]["problems"])
    right = json.loads(json.dumps(wrong))
    right["recommendations"][0]["rationale"] = right["recommendations"][0]["rationale"].replace(
        "10,000 ש״ח", "10,000 אגורות (100.00 ש״ח)")
    assert sc.run_request(db, SID, out_root=out, attempt_runner=mock_runner(plan=right))["status"] == "approved"
