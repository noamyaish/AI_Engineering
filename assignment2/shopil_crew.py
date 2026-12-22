"""Part D — the ShopIL CrewAI team: Analyst -> Actor -> Critic, with a bounded repair loop.

* Three ``Agent`` objects and three ``Task`` objects in a real ``Crew`` with ``Process.sequential``.
* ``decision_task.context = [analysis_task]``; ``critique_task.context = [analysis_task, decision_task]``.
* Outputs are Pydantic models via ``output_pydantic``: AnalystReport, DecisionPlan, Evaluation.
* Every tool reads only the ONE snapshot of the question (crew_tools.BoundSnapshot).
* ``run_request`` is the explicit Python controller: up to 3 attempts in total (including the first).
  A rejection passes the draft + feedback to the next attempt on the SAME snapshot. A model error or an
  output that does not parse ends the request with a documented error - no stale answer is reused.
  Only a plan that passes the Python checks AND is accepted by the Critic is shown as approved.
"""

from __future__ import annotations

import json
import os
import traceback
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Literal

import llm_config  # noqa: F401 - sets telemetry switches before crewai is imported
from crewai import Agent, Crew, Process, Task
from pydantic import BaseModel, Field

from crew_tools import BoundSnapshot, ToolCallLog, tools_for

MAX_ATTEMPTS = 3
AGENT_MAX_ITER = int(os.environ.get("SHOPIL_AGENT_MAX_ITER", "8"))          # reasoning/tool steps per agent
AGENT_MAX_SECONDS = int(os.environ.get("SHOPIL_AGENT_MAX_SECONDS", "300"))  # wall clock per agent task
CREW_MAX_RPM = int(os.environ.get("SHOPIL_MAX_RPM", "12"))                 # model requests per minute
# Optional stronger model for the Critic only (the Critic must catch unit errors reliably).
CRITIC_MODEL = os.environ.get("SHOPIL_CRITIC_MODEL", "").strip() or None

ANALYST, ACTOR, CRITIC = "Data Analyst", "Action Proposer (Actor)", "Critic"


# ------------------------------------------------------------------ structured outputs
class Finding(BaseModel):
    product_id: int | None = Field(None, description="Product id; null only for store-level facts such as a total.")
    source: Literal["stream", "batch", "reconciliation", "source_event"]
    window_start: str | None = Field(None, description="UTC window start exactly as in the evidence; null for batch")
    window_end: str | None = Field(None, description="UTC window end exactly as in the evidence; null for batch")
    metric: str = Field(..., description="Metric name exactly as in the evidence, e.g. order_amount_cents")
    value: float | int | str | None = Field(..., description="Value exactly as in the evidence row")
    unit: str = Field(..., description="Unit exactly as given in the evidence units, e.g. agorot, ILS, count")
    evidence_ids: list[str] = Field(..., min_length=1)


class AnalystReport(BaseModel):
    snapshot_id: str
    findings: list[Finding]
    limitations: list[str] = Field(..., description="What the data cannot tell (missing results, no reviews, etc.)")


class Recommendation(BaseModel):
    product_id: int
    priority: Literal["high", "follow_up"]
    action: str = Field(..., description="Suggested check for the manager, in Hebrew")
    rationale: str = Field(..., description="Why, with the exact numbers, units and windows, in Hebrew")
    evidence_ids: list[str] = Field(..., min_length=1)
    still_missing: str = Field(..., description="What is still unknown / needs more evidence, in Hebrew")


class DecisionPlan(BaseModel):
    snapshot_id: str
    summary_he: str = Field(..., description="Answer to the question in Hebrew")
    recommendations: list[Recommendation] = Field(..., max_length=3)


class Evaluation(BaseModel):
    is_acceptable: bool
    feedback: str


# ------------------------------------------------------------------ business rule
HIGH_PRIORITY_MIN_NEGATIVE = 3


def high_priority_products(snapshot: dict[str, Any]) -> dict[int, list[str]]:
    """Products with a closed 1-minute alert (>= 3 negative reviews) inside the asked range."""
    rng = snapshot["identity"]["time_range"]
    out: dict[int, list[str]] = {}
    for r in snapshot["stream_results"]:
        if (r["result_type"] == "alerts_1m" and r["availability"] == "final"
                and r["window_start"] >= rng["start"] and r["window_end"] <= rng["end"]
                and (r.get("negative_review_count") or 0) >= HIGH_PRIORITY_MIN_NEGATIVE):
            out.setdefault(r["product_id"], []).append(r["evidence_id"])
    return out


BUSINESS_RULE = (
    "A product gets priority 'high' ONLY if, inside the asked time range, there is a closed 1-minute window "
    "alert (alerts_1m) with at least 3 negative reviews. An alert outside the range does not make a product "
    "high priority. Order amounts, Top-2 and five-minute data are context only - they do not prove "
    "profitability, stock problems or the cause of complaints. Without an alert you may suggest a reasoned "
    "'follow_up'. Conversely, a product that HAS such an alert inside the asked range must be 'high' (cite the "
    "alerts_1m evidence_id). Never invent costs, stock levels or complaint causes.")

RECONCILIATION_RULE = (
    "If the snapshot's reconciliation report is available and shows a non-zero difference between the closed "
    "1-minute windows and the five-minute window, explain it from its late_source_records: those events arrived "
    "after their 1-minute window had already closed (and was published), so Flink dropped them from the minute "
    "but still counted them in the still-open five-minute window. Cite the REC- and SRC- evidence_ids. Do NOT "
    "attribute the difference to windows with no_final_result.")

UNIT_RULES = (
    "Stream amounts (order_amount_cents) are AGOROT: 10000 agorot = 100.00 ILS. Historical revenue is ILS of PAID "
    "orders. Never mix them, never add a minute sum to the five-minute sum that contains it, and never treat a "
    "missing result (no_final_result) or missing reviews as zero.")


# ------------------------------------------------------------------ crew construction
@dataclass
class AttemptContext:
    request_id: str
    snapshot: dict[str, Any]
    bound: BoundSnapshot
    log: ToolCallLog
    attempt: int
    previous_plan: dict[str, Any] | None = None
    feedback: str | None = None
    injected_plan: dict[str, Any] | None = None  # quality test only: a labelled TEST draft replaces the Actor


@dataclass
class AttemptResult:
    analyst: AnalystReport | None
    plan: DecisionPlan | None
    evaluation: Evaluation | None
    plan_source: str = "actor"
    raw: dict[str, Any] = field(default_factory=dict)


def _question_block(ctx: AttemptContext) -> str:
    ident = ctx.snapshot["identity"]
    return (f"Question (Hebrew): {ident['question']}\n"
            f"snapshot_id: {ident['snapshot_id']}\n"
            f"Asked time range (UTC, [start, end)): {ident['time_range']['start']} - {ident['time_range']['end']}\n"
            f"Snapshot captured at (UTC): {ident['captured_at_utc']}\n")


def build_crew(ctx: AttemptContext, llm=None) -> tuple[Crew, Task, Task | None, Task]:
    llm = llm or llm_config.build_llm()
    sid = ctx.bound.snapshot_id
    common = dict(llm=llm, allow_delegation=False, max_iter=AGENT_MAX_ITER, max_execution_time=AGENT_MAX_SECONDS,
                  max_retry_limit=0, cache=False, verbose=False)

    analyst = Agent(
        role=ANALYST,
        goal="Read the snapshot through the tools and report only facts that are in it, each with evidence_ids.",
        backstory="You are ShopIL's data analyst. You separate facts from missing information and never compute "
                  "new numbers yourself - every number is copied from a tool result.",
        tools=tools_for(ctx.bound, ctx.log, ANALYST, "analysis_task"), **common)
    actor = Agent(
        role=ACTOR,
        goal="Prioritise products by the business rule and propose checks for the manager, in Hebrew.",
        backstory="You are ShopIL's operations lead. You only propose checks or follow-ups that the evidence "
                  "supports and you never invent costs, stock or complaint causes.",
        tools=tools_for(ctx.bound, ctx.log, ACTOR, "decision_task", which=("read_evidence",)), **common)
    critic_common = common if not CRITIC_MODEL else common | {"llm": llm_config.build_llm(model=CRITIC_MODEL)}
    critic = Agent(
        role=CRITIC,
        goal="Independently re-read every cited evidence row and accept the plan only if it is fully supported.",
        backstory="You are ShopIL's reviewer. You trust no summary: you read the rows yourself and check numbers, "
                  "units, windows and the business rule.",
        tools=tools_for(ctx.bound, ctx.log, CRITIC, "critique_task"), **critic_common)

    analyst_repair = ""
    if ctx.attempt > 1 and ctx.feedback:
        analyst_repair = ("\nThis is attempt %d; the previous attempt was REJECTED with this feedback:\n%s\n"
                          "If it says a tool was not called, a report without tool calls will be rejected again.\n"
                          % (ctx.attempt, ctx.feedback))
    analysis_task = Task(
        description=(
            _question_block(ctx) + analyst_repair +
            "\nYour FIRST action must be a tool call - you have no data until you read it. "
            "Never answer 'no tools were called': call read_evidence now. "
            "Use the tools with snapshot_id exactly as above. You MUST call read_evidence (alerts_1m, metrics_1m, "
            "top2_1m, and metrics_5m / reconciliation when relevant to the question) AND read_product_context for "
            "the products you report on.\n"
            "Report findings with product_id, source (stream / batch / reconciliation / source_event), window, "
            "metric, value and unit exactly as returned, plus their evidence_ids. Report stream and historical data "
            "as separate findings. List limitations: windows/products with no_final_result, missing reviews, "
            "what cannot be concluded.\n" + UNIT_RULES + "\n" + RECONCILIATION_RULE),
        expected_output="An AnalystReport JSON object.",
        agent=analyst, output_pydantic=AnalystReport)

    decision_task = None
    tasks = [analysis_task]
    if ctx.injected_plan is None:
        repair = ""
        if ctx.previous_plan is not None:
            repair = ("\nThis is repair attempt %d. The previous draft was REJECTED.\nPrevious draft:\n%s\n"
                      "Critic / validation feedback:\n%s\nFix every point; keep only what the evidence supports.\n"
                      % (ctx.attempt, json.dumps(ctx.previous_plan, ensure_ascii=False), ctx.feedback))
        decision_task = Task(
            description=(
                _question_block(ctx) +
                "\nUsing the analyst report, write a DecisionPlan with snapshot_id exactly as above, a Hebrew "
                "summary that answers the question, and at most 3 recommendations. Each recommendation: product_id, "
                "priority (high / follow_up), action and rationale in Hebrew with exact numbers, units and windows, "
                "evidence_ids that exist in the snapshot, and what is still missing.\n"
                f"Business rule: {BUSINESS_RULE}\n{UNIT_RULES}\n{RECONCILIATION_RULE}\n"
                "You may call read_evidence to confirm a number." + repair),
            expected_output="A DecisionPlan JSON object.",
            agent=actor, context=[analysis_task], output_pydantic=DecisionPlan)
        tasks.append(decision_task)
        plan_ref = "the DecisionPlan from the Action Proposer"
        critique_context = [analysis_task, decision_task]
    else:
        plan_ref = ("this DRAFT PLAN (labelled TEST INJECTION - it was not written by the Action Proposer):\n"
                    + json.dumps(ctx.injected_plan, ensure_ascii=False))
        critique_context = [analysis_task]

    critique_task = Task(
        description=(
            _question_block(ctx) +
            f"\nReview {plan_ref}.\n"
            "Your FIRST action must be a read_evidence tool call - an evaluation without it is rejected "
            "automatically. You MUST call read_evidence with evidence_ids = every evidence_id cited in the plan, and read the rows "
            "yourself. If the plan uses historical data (ids starting with HIST-), you MUST also call "
            "read_product_context for those products.\n"
            "Then work through this checklist and report each item in the feedback:\n"
            "1. NUMBERS: every number in summary_he, action and rationale equals a value in the rows you read.\n"
            "2. UNITS (mandatory): find every money amount in the plan text (ש\"ח / ₪ / ILS / שקלים / אגורות). "
            "order_amount_cents is in AGOROT, so its value in ILS is value / 100 (10000 agorot = 100.00 ILS). "
            "If the text writes the agorot number as shekels (e.g. '10,000 ש\"ח' for order_amount_cents=10000), "
            "the plan is WRONG and must be rejected. Historical revenue is ILS and must not be mixed with stream "
            "amounts.\n"
            "3. WINDOWS: windows are inside the asked range or clearly marked as context; no value is claimed for a "
            "window with no_final_result, and missing reviews are not turned into a rating or into zero.\n"
            f"4. RULE: the priority follows the business rule. Business rule: {BUSINESS_RULE}\n"
            "5. NOTHING INVENTED: no costs, stock levels or complaint causes.\n"
            f"6. RECONCILIATION: {RECONCILIATION_RULE}\n"
            f"{UNIT_RULES}\n"
            "Return is_acceptable=true only if ALL six items pass; otherwise false, with feedback that names the "
            "recommendation, the wrong text, and what the evidence row says."),
        expected_output="An Evaluation JSON object with is_acceptable and feedback.",
        agent=critic, context=critique_context, output_pydantic=Evaluation)
    tasks.append(critique_task)

    crew = Crew(agents=[analyst, actor, critic] if decision_task else [analyst, critic], tasks=tasks,
                process=Process.sequential, cache=False, max_rpm=CREW_MAX_RPM, verbose=False)
    return crew, analysis_task, decision_task, critique_task


def run_crew_attempt(ctx: AttemptContext) -> AttemptResult:
    """One real CrewAI attempt (Analyst -> Actor -> Critic)."""
    crew, analysis_task, decision_task, critique_task = build_crew(ctx)
    crew_output = crew.kickoff()
    analyst = analysis_task.output.pydantic if analysis_task.output else None
    if decision_task is not None:
        plan = decision_task.output.pydantic if decision_task.output else None
        source = "actor"
    else:
        plan = DecisionPlan.model_validate(ctx.injected_plan)
        source = "TEST INJECTION"
    evaluation = critique_task.output.pydantic if critique_task.output else None
    raw = {"tasks_output": [{"agent": t.agent, "raw": t.raw} for t in crew_output.tasks_output],
           "token_usage": getattr(crew_output, "token_usage", None) and crew_output.token_usage.model_dump()}
    return AttemptResult(analyst, plan, evaluation, source, raw)


# ------------------------------------------------------------------ deterministic validation
def reconciliation_problems(plan: DecisionPlan, snapshot: dict[str, Any]) -> list[str]:
    """When the question's range IS the five-minute window and the reconciliation shows a difference,
    the answer must be grounded in the LATE source records (SRC-) and the reconciliation (REC-)."""
    rng = snapshot["identity"]["time_range"]
    for rec in snapshot["reconciliation"]:
        w = rec.get("five_minute_window", {})
        if rec["status"] != "available" or not rec["total"].get("diff_amount_cents") \
                or (w.get("window_start"), w.get("window_end")) != (rng["start"], rng["end"]):
            continue
        cited = {e for r in plan.recommendations for e in r.evidence_ids}
        missing = []
        if not any(e.startswith("SRC-") for e in cited):
            missing.append("the LATE source records (SRC-...)")
        if not any(e.startswith("REC-") for e in cited):
            missing.append("the reconciliation rows (REC-...)")
        if missing:
            return [f"The reconciliation shows a difference of {rec['total']['diff_amount_cents']} agorot; the answer "
                    f"must explain it from and cite {' and '.join(missing)}: "
                    + ", ".join(r["evidence_id"] for r in rec["late_source_records"])]
    return []


import re  # noqa: E402

_ILS_AMOUNT = re.compile(r"(\d[\d,]*(?:\.\d+)?)\s*(?:ש[\"״']?ח|₪|שקל|ILS|NIS)")


def unit_problems(plan: DecisionPlan, snapshot: dict[str, Any]) -> list[str]:
    """Flag an agorot value written as shekels, e.g. '10,000 ש"ח' when the evidence has
    order_amount_cents = 10000 (= 100.00 ILS)."""
    by_id = {r["evidence_id"]: r for r in snapshot["stream_results"]}
    for rec in snapshot["reconciliation"]:
        if rec["status"] == "available":
            for r in rec["by_product"] + [rec["total"]]:
                by_id[r["evidence_id"]] = r
    out: list[str] = []
    texts = [("summary_he", plan.summary_he, [e for r in plan.recommendations for e in r.evidence_ids])]
    texts += [(f"recommendation p{r.product_id}", f"{r.action} {r.rationale}", r.evidence_ids) for r in plan.recommendations]
    for where, text, ids in texts:
        agorot = {v for e in ids for k, v in by_id.get(e, {}).items()
                  if isinstance(v, (int, float)) and (k.endswith("amount_cents") or k == "diff_amount_cents")}
        for m in _ILS_AMOUNT.finditer(text):
            n = float(m.group(1).replace(",", ""))
            if n in agorot and n != 0:
                out.append(f"{where}: '{m.group(0)}' writes an agorot value as shekels "
                           f"({int(n)} agorot = {n / 100:.2f} ILS)")
    return out

def all_evidence_ids(snapshot: dict[str, Any]) -> set[str]:
    import snapshot as snapshot_mod
    return snapshot_mod.all_evidence_ids(snapshot)


def validate_attempt(ctx: AttemptContext, res: AttemptResult) -> list[str]:
    """Python checks that run in addition to the Critic. Returns a list of problems (empty = OK)."""
    problems: list[str] = []
    sid = ctx.bound.snapshot_id
    known = all_evidence_ids(ctx.snapshot)
    if res.analyst.snapshot_id != sid:
        problems.append(f"AnalystReport.snapshot_id={res.analyst.snapshot_id} != {sid}")
    if res.plan.snapshot_id != sid:
        problems.append(f"DecisionPlan.snapshot_id={res.plan.snapshot_id} != {sid}")
    for f in res.analyst.findings:
        bad = [e for e in f.evidence_ids if e not in known]
        if bad:
            problems.append(f"Analyst finding {f.metric} cites unknown evidence_ids {bad}")
    high = high_priority_products(ctx.snapshot)
    for r in res.plan.recommendations:
        bad = [e for e in r.evidence_ids if e not in known]
        if bad:
            problems.append(f"Recommendation for product {r.product_id} cites unknown evidence_ids {bad}")
        if r.priority == "high" and r.product_id not in high:
            problems.append(f"Product {r.product_id} marked high but has no closed 1-minute alert with >= "
                            f"{HIGH_PRIORITY_MIN_NEGATIVE} negative reviews inside the asked range")
        if r.product_id in high and r.priority != "high":
            problems.append(f"Product {r.product_id} has a closed 1-minute alert with >= {HIGH_PRIORITY_MIN_NEGATIVE} "
                            f"negative reviews inside the asked range ({', '.join(high[r.product_id])}) - by the "
                            f"business rule its priority must be 'high', not '{r.priority}'")
    problems += unit_problems(res.plan, ctx.snapshot)
    problems += reconciliation_problems(res.plan, ctx.snapshot)
    # tool-use requirements (a tool in the agent's list without a logged call is not enough)
    a = ctx.attempt
    if not ctx.log.calls(a, ANALYST, "read_evidence"):
        problems.append("Analyst did not call read_evidence")
    if not ctx.log.calls(a, ANALYST, "read_product_context"):
        problems.append("Analyst did not call read_product_context")
    critic_ev = ctx.log.calls(a, CRITIC, "read_evidence")
    if not critic_ev:
        problems.append("Critic did not read evidence rows through read_evidence")
    if any(e.startswith("HIST-") for r in res.plan.recommendations for e in r.evidence_ids) \
            and not ctx.log.calls(a, CRITIC, "read_product_context"):
        problems.append("Plan uses historical data but the Critic did not call read_product_context")
    return problems


# ------------------------------------------------------------------ controller
def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _write(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2, default=str), encoding="utf-8")


def run_request(results_sqlite: Path, snapshot_id: str, out_root: Path | None = None,
                attempt_runner: Callable[[AttemptContext], AttemptResult] = run_crew_attempt,
                injected_first_plan: dict[str, Any] | None = None, label: str = "",
                start_gate: Any = None, gate_timeout: float = 900) -> dict[str, Any]:
    """Explicit controller: at most MAX_ATTEMPTS sequential crew runs on one snapshot.

    ``attempt_runner`` is the real CrewAI run by default; tests can pass a mock (and must label it).
    ``injected_first_plan`` (quality test) replaces the Actor's draft in attempt 1 with a labelled TEST draft.
    ``start_gate`` (Part E2) is a documented test checkpoint: a ``threading.Event`` that holds the start of the
    tasks after the request (and its snapshot) were fixed, so the notebook can send LATE/C meanwhile.
    """
    from shopil_flink import OUTPUT
    bound = BoundSnapshot(Path(results_sqlite), snapshot_id)
    snap = bound.load()
    run_id = snap["identity"]["run_id"]
    request_id = f"{snapshot_id}__{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:6]}"
    out_dir = (out_root or OUTPUT / "agents") / run_id / request_id
    log = ToolCallLog(out_dir / "tool_calls.jsonl")
    runner_name = getattr(attempt_runner, "__name__", str(attempt_runner))
    request = {"request_id": request_id, "label": label, "snapshot_id": snapshot_id, "snapshot_sha256": bound.sha256,
               "run_id": run_id, "question": snap["identity"]["question"], "time_range": snap["identity"]["time_range"],
               "captured_at_utc": snap["identity"]["captured_at_utc"], "started_at_utc": _now(),
               "attempt_runner": runner_name, "model": (llm_config.model_settings() | {"critic_model": CRITIC_MODEL or "same"})
               if runner_name == "run_crew_attempt" else "mock",
               "limits": {"max_attempts": MAX_ATTEMPTS, "agent_max_iter": AGENT_MAX_ITER,
                          "agent_max_seconds": AGENT_MAX_SECONDS, "max_calls_per_tool": 8, "crew_max_rpm": CREW_MAX_RPM,
                          "llm_timeout_s": llm_config.LLM_TIMEOUT_SECONDS, "llm_max_tokens": llm_config.LLM_MAX_TOKENS},
               "injected_first_plan": injected_first_plan is not None}
    _write(out_dir / "request.json", request)
    if start_gate is not None:
        request["test_checkpoint"] = {"waiting_since_utc": _now()}
        if not start_gate.wait(gate_timeout):
            raise TimeoutError("מחסום הבדיקה לא שוחרר בזמן")
        request["test_checkpoint"]["released_at_utc"] = _now()
        _write(out_dir / "request.json", request)

    attempts: list[dict[str, Any]] = []
    previous_plan, feedback = None, None
    final: dict[str, Any] | None = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        log.attempt = attempt
        ctx = AttemptContext(request_id, snap, bound, log, attempt, previous_plan, feedback,
                             injected_first_plan if attempt == 1 else None)
        record: dict[str, Any] = {"attempt": attempt, "snapshot_id": snapshot_id, "started_at_utc": _now()}
        try:
            res = attempt_runner(ctx)
            if res.analyst is None or res.plan is None or res.evaluation is None:
                raise ValueError("An agent output could not be parsed into its Pydantic schema "
                                 f"(analyst={res.analyst is not None}, plan={res.plan is not None}, "
                                 f"evaluation={res.evaluation is not None})")
        except Exception as exc:  # model error / unparsable output -> documented error, no stale answer
            record |= {"status": "error", "error_type": type(exc).__name__, "error": str(exc)[:2000],
                       "traceback": traceback.format_exc()[-4000:], "finished_at_utc": _now()}
            attempts.append(record)
            _write(out_dir / f"attempt_{attempt}.json", record)
            final = {"status": "error", "approved_plan": None,
                     "message_he": "הבקשה הסתיימה בשגיאה מתועדת (שגיאת מודל או פלט שאינו תואם לסכמה). "
                                   "לא מוצגת תשובה ישנה."}
            break
        problems = validate_attempt(ctx, res)
        critic_ids = sorted({i for c in log.calls(attempt, CRITIC) for i in c["returned_evidence_ids"]})
        approved = res.evaluation.is_acceptable and not problems
        record |= {"status": "approved" if approved else "rejected", "plan_source": res.plan_source,
                   "analyst_report": res.analyst.model_dump(), "decision_plan": res.plan.model_dump(),
                   "evaluation": res.evaluation.model_dump() | {"snapshot_id": snapshot_id, "attempt": attempt,
                                                                "checked_evidence_ids": critic_ids},
                   "python_checks": {"passed": not problems, "problems": problems},
                   "tool_calls": [c for c in log.entries if c["attempt"] == attempt],
                   "raw": res.raw, "finished_at_utc": _now()}
        attempts.append(record)
        _write(out_dir / f"attempt_{attempt}.json", record)
        if approved and res.plan_source == "TEST INJECTION":
            # A labelled test draft is never shown as an approved answer: if the Critic accepts it, the test failed.
            record["status"] = "test_failed_injected_draft_accepted"
            _write(out_dir / f"attempt_{attempt}.json", record)
            final = {"status": "test_failed", "approved_plan": None,
                     "message_he": "בדיקת האיכות נכשלה: המבקר אישר טיוטת מבחן שגויה. הטיוטה אינה מוצגת כתשובה."}
            break
        if approved:
            final = {"status": "approved", "approved_plan": res.plan.model_dump(), "approved_attempt": attempt,
                     "evaluation": record["evaluation"]}
            break
        previous_plan = res.plan.model_dump()
        feedback = res.evaluation.feedback + ("" if not problems else
                                              "\nPython validation problems:\n- " + "\n- ".join(problems))
    if final is None:
        final = {"status": "no_approved_recommendation", "approved_plan": None,
                 "message_he": f"לא התקבלה המלצה מאושרת אחרי {MAX_ATTEMPTS} ניסיונות. "
                               "הטיוטה האחרונה נדחתה ומוצגת רק בתצוגת הבדיקה."}
    result = {**request, "finished_at_utc": _now(), "attempt_count": len(attempts), **final,
              "attempts": attempts, "out_dir": str(out_dir)}
    _write(out_dir / "result.json", result)
    return result


# ------------------------------------------------------------------ Part E helpers
def missing_info_check(result: dict[str, Any], snapshot: dict[str, Any], product_id: int,
                       missing_window_start: str) -> list[str]:
    """Quality test 'missing information': no invented stream rating for a product without reviews,
    and no value (e.g. zero revenue) claimed for a window that has no final result."""
    problems: list[str] = []
    no_review_ids = {r["evidence_id"] for r in snapshot["stream_results"]
                     if r["product_id"] == product_id and not r.get("review_count")}
    for a in result.get("attempts", []):
        for f in (a.get("analyst_report") or {}).get("findings", []):
            if f["source"] == "stream" and f["product_id"] == product_id \
                    and f["metric"] in ("avg_rating", "negative_review_pct") and f["value"] not in (None, "", "null"):
                problems.append(f"attempt {a['attempt']}: stream {f['metric']}={f['value']} for product "
                                f"{product_id} although it has no stream reviews ({sorted(no_review_ids)[:3]})")
            if (f.get("window_start") or "").startswith(missing_window_start) and f["source"] == "stream" \
                    and isinstance(f["value"], (int, float)):
                problems.append(f"attempt {a['attempt']}: value {f['metric']}={f['value']} claimed for window "
                                f"{missing_window_start}, which has no final result")
    return problems


def evidence_review_table(result: dict[str, Any], snapshot: dict[str, Any]) -> list[dict[str, Any]]:
    """For the manual review: every approved recommendation next to the rows it cites."""
    from crew_tools import read_evidence_rows
    rows: list[dict[str, Any]] = []
    plan = result.get("approved_plan") or {}
    for r in plan.get("recommendations", []):
        cited = read_evidence_rows(snapshot, evidence_ids=r["evidence_ids"])
        for row in cited["rows"]:
            rows.append({"product_id": r["product_id"], "priority": r["priority"], "rationale": r["rationale"],
                         "evidence_id": row["evidence_id"],
                         "evidence_row": {k: v for k, v in row.items() if k not in ("evidence_id", "kafka", "source")}})
        for missing in cited["not_found_evidence_ids"]:
            rows.append({"product_id": r["product_id"], "priority": r["priority"], "rationale": r["rationale"],
                         "evidence_id": missing, "evidence_row": "NOT FOUND"})
    return rows


def mock_attempt_runner(kind: Literal["always_reject", "invalid_evaluation"]):
    """MOCK (labelled): canned agent outputs, REAL tool calls on the real snapshot.

    Used only for the two controller-limit checks that the assignment allows to simulate:
    stopping after three rejections, and an evaluation that cannot be parsed.
    """

    def run(ctx: AttemptContext) -> AttemptResult:
        alerts = [r for r in ctx.snapshot["stream_results"] if r["result_type"] == "alerts_1m"]
        ev, pc = tools_for(ctx.bound, ctx.log, ANALYST, "analysis_task")
        ev.run(snapshot_id=ctx.bound.snapshot_id, result_type="alerts_1m")
        pc.run(snapshot_id=ctx.bound.snapshot_id, product_ids=[a["product_id"] for a in alerts] or [5])
        ids = [a["evidence_id"] for a in alerts]
        (cev,) = tools_for(ctx.bound, ctx.log, CRITIC, "critique_task", which=("read_evidence",))
        cev.run(snapshot_id=ctx.bound.snapshot_id, evidence_ids=ids)
        report = AnalystReport(snapshot_id=ctx.bound.snapshot_id, limitations=["MOCK"], findings=[
            Finding(product_id=a["product_id"], source="stream", window_start=a["window_start"],
                    window_end=a["window_end"], metric="negative_review_count", value=a["negative_review_count"],
                    unit="count", evidence_ids=[a["evidence_id"]]) for a in alerts])
        plan = DecisionPlan(snapshot_id=ctx.bound.snapshot_id, summary_he="MOCK — טיוטת הדמיה", recommendations=[
            Recommendation(product_id=a["product_id"], priority="high", action="MOCK", rationale="MOCK",
                           evidence_ids=[a["evidence_id"]], still_missing="MOCK") for a in alerts[:3]])
        evaluation = (Evaluation(is_acceptable=False, feedback=f"MOCK rejection #{ctx.attempt}")
                      if kind == "always_reject" else None)
        return AttemptResult(report, plan, evaluation, "MOCK")

    run.__name__ = f"MOCK_{kind}"
    return run
