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
    critic = Agent(
        role=CRITIC,
        goal="Independently re-read every cited evidence row and accept the plan only if it is fully supported.",
        backstory="You are ShopIL's reviewer. You trust no summary: you read the rows yourself and check numbers, "
                  "units, windows and the business rule.",
        tools=tools_for(ctx.bound, ctx.log, CRITIC, "critique_task"), **common)

    analysis_task = Task(
        description=(
            _question_block(ctx) +
            "\nUse the tools with snapshot_id exactly as above. You MUST call read_evidence (alerts_1m, metrics_1m, "
            "top2_1m, and metrics_5m / reconciliation when relevant to the question) AND read_product_context for "
            "the products you report on.\n"
            "Report findings with product_id, source (stream / batch / reconciliation / source_event), window, "
            "metric, value and unit exactly as returned, plus their evidence_ids. Report stream and historical data "
            "as separate findings. List limitations: windows/products with no_final_result, missing reviews, "
            "what cannot be concluded.\n" + UNIT_RULES),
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
                f"Business rule: {BUSINESS_RULE}\n{UNIT_RULES}\n"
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
            "You MUST call read_evidence with evidence_ids = every evidence_id cited in the plan, and read the rows "
            "yourself. If the plan uses historical data (ids starting with HIST-), you MUST also call "
            "read_product_context for those products. Check: every number and unit matches the rows "
            "(agorot vs ILS!), windows are inside the asked range or clearly marked as context, the priority follows "
            f"the business rule, and nothing is invented.\nBusiness rule: {BUSINESS_RULE}\n{UNIT_RULES}\n"
            "Return is_acceptable=true only if everything is supported; otherwise false with concrete feedback "
            "(which recommendation, which number, what the evidence says)."),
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
                injected_first_plan: dict[str, Any] | None = None, label: str = "") -> dict[str, Any]:
    """Explicit controller: at most MAX_ATTEMPTS sequential crew runs on one snapshot.

    ``attempt_runner`` is the real CrewAI run by default; tests can pass a mock (and must label it).
    ``injected_first_plan`` (quality test) replaces the Actor's draft in attempt 1 with a labelled TEST draft.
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
               "attempt_runner": runner_name, "model": llm_config.model_settings() if runner_name == "run_crew_attempt" else "mock",
               "limits": {"max_attempts": MAX_ATTEMPTS, "agent_max_iter": AGENT_MAX_ITER,
                          "agent_max_seconds": AGENT_MAX_SECONDS, "max_calls_per_tool": 8, "crew_max_rpm": CREW_MAX_RPM,
                          "llm_timeout_s": llm_config.LLM_TIMEOUT_SECONDS, "llm_max_tokens": llm_config.LLM_MAX_TOKENS},
               "injected_first_plan": injected_first_plan is not None}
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
