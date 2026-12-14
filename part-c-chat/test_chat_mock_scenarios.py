"""Part D chat experiments that do NOT need an API key.

    cd part-c-chat && uv run python test_chat_mock_scenarios.py

*** Every test here is marked [MOCK]: the Generator/Evaluator are scripted fakes. ***
The evidence packs, DuckDB batch data and SQLite stream DB are REAL.
The real-model reject -> fix -> approve path is recorded in eval_audit_log.jsonl (see README).
Mock audit records go to submission/results/chat/mock_audit_log.jsonl, never to the real log.
"""
from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path
from types import SimpleNamespace

import agent
from agent import Evaluation, answer_with_refinement
from evidence import BASE_DIR, build_evidence_pack

sys.path.insert(0, str(BASE_DIR / "streaming-course-demo" / "src"))
from streaming_lab.engine import StreamEngine  # noqa: E402
from streaming_lab.events import teaching_fixture  # noqa: E402

OUT = BASE_DIR / "submission" / "results" / "chat"
agent.AUDIT_LOG_PATH = OUT / "mock_audit_log.jsonl"
results: list[dict] = []


class MockClient:
    """[MOCK] scripted generator drafts + evaluator verdicts; records every prompt it receives."""

    def __init__(self, drafts: list[str], verdicts: list[Evaluation | None]):
        self.drafts, self.verdicts = list(drafts), list(verdicts)
        self.gen_prompts: list[str] = []
        self.eval_prompts: list[str] = []
        self.chat = SimpleNamespace(completions=SimpleNamespace(create=self._create))
        self.beta = SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(parse=self._parse)))

    def _create(self, *, messages, **_):
        self.gen_prompts.append(messages[-1]["content"])
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=self.drafts.pop(0)))])

    def _parse(self, *, messages, **_):
        self.eval_prompts.append(messages[-1]["content"])
        return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(parsed=self.verdicts.pop(0)))])


def record(name: str, ok: bool, details: dict) -> None:
    results.append({"test": name, "pass": ok, **details})
    print(f"{'PASS' if ok else 'FAIL'}  {name}")


def make_stream_db(n_deliveries: int) -> tuple[str, StreamEngine, list]:
    directory = OUT / "concurrent"
    if directory.exists():
        shutil.rmtree(directory)
    path = directory / "stream.db"
    engine = StreamEngine(path, window_seconds=60, grace_seconds=10, out_of_order_seconds=0, alert_threshold=3)
    data = teaching_fixture()
    for item in data[:n_deliveries]:
        engine.ingest(item.event, offset=item.offset)
    return str(path.relative_to(BASE_DIR)), engine, data


def test_three_rejections(db: str) -> None:
    pack = build_evidence_pack("[MOCK] שאלת בדיקה לעצירה אחרי 3 דחיות", db)
    bad = Evaluation(is_acceptable=False, feedback="[MOCK] המספר אינו תואם לראיות")
    client = MockClient(["טיוטה 1", "טיוטה 2", "טיוטה 3"], [bad, bad, bad])
    r = answer_with_refinement(pack.question, pack, [], client=client, model="mock")
    ok = r["status"] == "rejected_max_attempts" and len(r["attempts"]) == 3 and "לא התקבלה תשובה מאושרת" in r["final_answer"]
    record("[MOCK] stop after 3 rejections", ok, {"status": r["status"], "attempts": len(r["attempts"]),
                                                   "final_answer": r["final_answer"]})


def test_reject_then_fix(db: str) -> None:
    pack = build_evidence_pack("[MOCK] מהי ההכנסה ב-Batch?", db)
    wrong = "ההכנסה היא 97,210.10 אגורות"  # wrong unit on purpose
    fixed = "לפי Batch (marts.fct_orders, הזמנות paid בלבד): 97,210.10 ₪"
    client = MockClient([wrong, fixed], [
        Evaluation(is_acceptable=False, feedback="[MOCK] יחידה שגויה: Batch בשקלים ולא באגורות"),
        Evaluation(is_acceptable=True, feedback="[MOCK] תקין"),
    ])
    r = answer_with_refinement(pack.question, pack, [], client=client, model="mock")
    second = client.gen_prompts[1]
    ok = (r["status"] == "approved" and r["final_answer"] == fixed
          and wrong in second and "יחידה שגויה" in second)  # retry got draft + feedback + same evidence
    record("[MOCK] rejected draft -> feedback -> fixed -> re-evaluated", ok,
           {"status": r["status"], "attempts": [(a["is_acceptable"], a["feedback"]) for a in r["attempts"]]})


def test_invalid_evaluation(db: str) -> None:
    pack = build_evidence_pack("[MOCK] פלט הערכה לא תקין", db)
    client = MockClient(["טיוטה"], [None])
    r = answer_with_refinement(pack.question, pack, [], client=client, model="mock")
    record("[MOCK] invalid evaluator output -> documented error state", r["status"] == "error",
           {"status": r["status"], "final_answer": r["final_answer"]})


def test_missing_product(db: str) -> None:
    pack = build_evidence_pack("מה ההכנסה של מוצר 999 ומה הדירוג של מוצר 5?", db)
    ok = (pack.batch_data["requested_product_ids_not_in_catalog"] == [999]
          and {r["product_id"] for r in pack.batch_data["clean_reviews_included"]} == {5})
    record("missing product 999 flagged as MISSING; product 5 reviews included", ok,
           {"missing": pack.batch_data["requested_product_ids_not_in_catalog"]})


def test_update_during_answer() -> None:
    db, engine, data = make_stream_db(10)  # offsets 0..9 committed, windows still open
    pack = build_evidence_pack("[MOCK] מה מצב החלונות הפתוחים?", db)
    cp_before = pack.stream_data["stream_meta"]["checkpoint"]
    injected = {}

    def on_draft(attempt: int, _draft: str) -> None:
        if attempt == 1:  # a valid, unique event arrives WHILE the answer is being produced/evaluated
            injected["result"] = engine.ingest(data[10].event, offset=10)

    client = MockClient(["טיוטה 1", "טיוטה 2"], [
        Evaluation(is_acceptable=False, feedback="[MOCK] נסה שוב"),
        Evaluation(is_acceptable=True, feedback="[MOCK] תקין"),
    ])
    answer_with_refinement(pack.question, pack, [], client=client, model="mock", on_draft=on_draft)
    prompts = client.gen_prompts + client.eval_prompts
    same_snapshot = all(pack.snapshot_id in p and f'"checkpoint": {cp_before}' in p for p in prompts)

    new_pack = build_evidence_pack("שאלה חדשה אחרי האירוע", db)
    cp_after = new_pack.stream_data["stream_meta"]["checkpoint"]
    open_before = pack.stream_data["order_totals_breakdown"]
    open_after = new_pack.stream_data["order_totals_breakdown"]
    engine.close()
    ok = (injected["result"]["status"] == "accepted" and same_snapshot
          and cp_after == cp_before + 1 and new_pack.snapshot_id != pack.snapshot_id
          and open_after["open_orders_provisional"] + open_after["closed_orders"]
          == open_before["open_orders_provisional"] + open_before["closed_orders"] + 1)
    record("[MOCK models, REAL stream] event during answer: G+E keep ONE snapshot; new question sees update", ok, {
        "injected_event": injected["result"], "prompts_checked": len(prompts),
        "all_prompts_same_snapshot_and_checkpoint": same_snapshot,
        "snapshot_1": pack.snapshot_id, "checkpoint_1": cp_before, "totals_1": open_before,
        "snapshot_2": new_pack.snapshot_id, "checkpoint_2": cp_after, "totals_2": open_after,
    })


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    agent.AUDIT_LOG_PATH.unlink(missing_ok=True)
    test_update_during_answer()
    db, engine, _ = make_stream_db(17)
    engine.close()
    test_three_rejections(db)
    test_reject_then_fix(db)
    test_invalid_evaluation(db)
    test_missing_product(db)
    (OUT / "mock_tests.json").write_text(json.dumps(results, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    passed = sum(r["pass"] for r in results)
    print(f"\n{passed}/{len(results)} passed -> {OUT.relative_to(BASE_DIR)}")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
