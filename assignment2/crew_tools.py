"""Part D2 — the two real data tools of the CrewAI team.

Both tools are bound to ONE snapshot (Part C2). Every call:
  * re-reads the immutable snapshot file and verifies its sha256 against the SQLite index,
  * checks that the snapshot_id argument is the bound one (no reading from another snapshot),
  * runs a defined filter - the model never sends SQL,
  * returns the snapshot_id and the evidence_ids of every row it returned,
  * is written to the tool-call log (agent, task, tool, parameters, snapshot_id, returned ids).

``max_usage_count`` caps the calls per tool instance - a limit on internal model/tool calls
that is separate from the 3-attempt Critic loop.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

from crewai.tools import BaseTool
from pydantic import BaseModel, Field, PrivateAttr

STREAM_FAMILIES = ["metrics_1m", "metrics_5m", "top2_1m", "alerts_1m"]
EVIDENCE_FAMILIES = STREAM_FAMILIES + ["reconciliation", "availability"]
MAX_CALLS_PER_TOOL = 8


class BoundSnapshot:
    """A read-only handle on one snapshot: path + sha256 from the SQLite index."""

    def __init__(self, results_sqlite: Path, snapshot_id: str):
        con = sqlite3.connect(f"file:{results_sqlite}?mode=ro", uri=True)
        try:
            row = con.execute("SELECT path, sha256, question FROM snapshots WHERE snapshot_id=?",
                              (snapshot_id,)).fetchone()
        finally:
            con.close()
        if row is None:
            raise KeyError(f"snapshot_id לא קיים באינדקס: {snapshot_id}")
        self.snapshot_id = snapshot_id
        self.path = Path(row[0])
        self.sha256 = row[1]
        self.question = row[2]
        self.load()  # fail fast if the file was modified

    def load(self) -> dict[str, Any]:
        payload = self.path.read_text(encoding="utf-8")
        if hashlib.sha256(payload.encode("utf-8")).hexdigest() != self.sha256:
            raise RuntimeError(f"הצילום {self.snapshot_id} שונה אחרי יצירתו - הקריאה נחסמה.")
        data = json.loads(payload)
        if data["identity"]["snapshot_id"] != self.snapshot_id:
            raise RuntimeError("מזהה הצילום בקובץ אינו תואם לאינדקס.")
        return data


class ToolCallLog:
    """Append-only log of every tool call (in memory + JSONL on disk)."""

    def __init__(self, path: Path | None = None):
        self.path = path
        self.entries: list[dict[str, Any]] = []
        self.attempt = 0
        self._lock = threading.Lock()
        if path:
            path.parent.mkdir(parents=True, exist_ok=True)

    def add(self, entry: dict[str, Any]) -> None:
        entry = {"at_utc": datetime.now(timezone.utc).isoformat(), "attempt": self.attempt, **entry}
        with self._lock:
            self.entries.append(entry)
            if self.path:
                with self.path.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(entry, ensure_ascii=False) + "\n")

    def calls(self, attempt: int, agent: str | None = None, tool: str | None = None) -> list[dict[str, Any]]:
        return [e for e in self.entries if e["attempt"] == attempt
                and (agent is None or e["agent"] == agent) and (tool is None or e["tool"] == tool)
                and e["status"] == "ok"]


def _ids(rows: list[dict[str, Any]]) -> list[str]:
    return [r["evidence_id"] for r in rows if isinstance(r, dict) and "evidence_id" in r]


class _SnapshotTool(BaseTool):
    """Common binding / logging for both tools."""

    _snap: BoundSnapshot = PrivateAttr()
    _log: ToolCallLog = PrivateAttr()
    _agent: str = PrivateAttr()
    _task: str = PrivateAttr()

    def bind(self, snap: BoundSnapshot, log: ToolCallLog, agent: str, task: str) -> "_SnapshotTool":
        self._snap, self._log, self._agent, self._task = snap, log, agent, task
        return self

    def _guarded(self, params: dict[str, Any], body) -> str:
        entry = {"agent": self._agent, "task": self._task, "tool": self.name, "params": params,
                 "bound_snapshot_id": self._snap.snapshot_id}
        if params.get("snapshot_id") != self._snap.snapshot_id:
            result = {"error": "snapshot_id mismatch: this tool may only read the snapshot bound to the question.",
                      "requested_snapshot_id": params.get("snapshot_id"),
                      "bound_snapshot_id": self._snap.snapshot_id}
            self._log.add(entry | {"status": "rejected", "returned_evidence_ids": []})
            return json.dumps(result, ensure_ascii=False)
        data = self._snap.load()
        result = body(data)
        returned = result.pop("_returned_ids")
        result = {"snapshot_id": self._snap.snapshot_id, **result}
        self._log.add(entry | {"status": "ok", "returned_evidence_ids": returned})
        return json.dumps(result, ensure_ascii=False, default=str)


# ---------------------------------------------------------------- read_evidence
class ReadEvidenceInput(BaseModel):
    snapshot_id: str = Field(..., description="The snapshot_id given in the task. Other snapshots are refused.")
    result_type: Literal["metrics_1m", "metrics_5m", "top2_1m", "alerts_1m", "reconciliation",
                         "availability", "all"] = Field(
        "all", description="Metric family to read. 'reconciliation' returns the minutes-vs-five-minutes "
                           "report, the LATE source records and the B-closure record.")
    product_id: int | None = Field(None, description="Optional product filter.")
    evidence_ids: list[str] | None = Field(
        None, description="Optional: read exactly these evidence_ids (any family). Use this to verify citations.")


class ReadEvidenceTool(_SnapshotTool):
    name: str = "read_evidence"
    description: str = (
        "Reads stream results saved in the fixed evidence snapshot: 1-minute and 5-minute product metrics, "
        "Top-2 ranking, alerts, availability (final / no_final_result) and the reconciliation report with "
        "LATE source records. Returns rows with window times, units and evidence_ids. No SQL is accepted.")
    args_schema: type[BaseModel] = ReadEvidenceInput
    max_usage_count: int | None = MAX_CALLS_PER_TOOL

    def _run(self, snapshot_id: str, result_type: str = "all", product_id: int | None = None,
             evidence_ids: list[str] | None = None) -> str:
        params = {"snapshot_id": snapshot_id, "result_type": result_type, "product_id": product_id,
                  "evidence_ids": evidence_ids}
        return self._guarded(params, lambda d: read_evidence_rows(d, result_type, product_id, evidence_ids))


def _reconciliation_items(data: dict[str, Any], product_id: int | None) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for rec in data["reconciliation"]:
        if rec["status"] != "available":
            items.append({k: v for k, v in rec.items() if k != "sql"})
            continue
        by_product = [r for r in rec["by_product"] if product_id is None or r["product_id"] == product_id]
        late = [r for r in rec["late_source_records"] if product_id is None or r["product_id"] == product_id]
        items.append({"status": "available", "five_minute_window": rec["five_minute_window"],
                      "definition": "closed 1-minute windows inside the 5-minute window vs the 5-minute window; "
                                    "computed by a fixed SQL query over the observed Flink results",
                      "by_product": by_product, "total": rec["total"], "late_source_records": late,
                      "b_closure_documentation": rec["b_closure_documentation"]})
    return items


def read_evidence_rows(data: dict[str, Any], result_type: str = "all", product_id: int | None = None,
                       evidence_ids: list[str] | None = None) -> dict[str, Any]:
    """The defined query behind read_evidence (pure function, also used by tests and the UI)."""
    stream = data["stream_results"]
    avail = data["availability"]
    header = {"question": data["identity"]["question"], "time_range": data["identity"]["time_range"],
              "units": {k: v for k, v in data["units"].items() if not k.startswith("hist_")},
              "semantic_rules_he": data["semantic_rules_he"]}
    if evidence_ids:
        wanted = set(evidence_ids)
        found: list[dict[str, Any]] = [r for r in stream + avail if r["evidence_id"] in wanted]
        for rec in _reconciliation_items(data, None):
            if rec["status"] != "available":
                continue
            for r in rec["by_product"] + rec["late_source_records"] + [rec["total"], rec["b_closure_documentation"]]:
                if r["evidence_id"] in wanted:
                    found.append(r)
        for r in data["batch"]["products"] + data["batch"]["recent_clean_reviews"]:
            if r["evidence_id"] in wanted:
                found.append(r)
        got = set(_ids(found))
        return {**header, "rows": found, "not_found_evidence_ids": sorted(wanted - got), "_returned_ids": sorted(got)}

    def keep(r):
        return product_id is None or r["product_id"] == product_id

    out: dict[str, Any] = dict(header)
    returned: list[str] = []
    families = STREAM_FAMILIES if result_type == "all" else [result_type]
    for fam in families:
        if fam in STREAM_FAMILIES:
            rows = [r for r in stream if r["result_type"] == fam and keep(r)]
            out[fam] = rows
            out[f"{fam}_availability"] = [a for a in avail if a["result_type"] == fam and keep(a)
                                          and a["status"] != "final"]
            returned += _ids(rows) + _ids(out[f"{fam}_availability"])
        elif fam == "availability":
            rows = [a for a in avail if keep(a)]
            out["availability"] = rows
            returned += _ids(rows)
        elif fam == "reconciliation":
            pass
    if result_type in ("reconciliation", "all"):
        items = _reconciliation_items(data, product_id)
        out["reconciliation"] = items
        for rec in items:
            if rec["status"] == "available":
                returned += _ids(rec["by_product"]) + _ids(rec["late_source_records"])
                returned += [rec["total"]["evidence_id"], rec["b_closure_documentation"]["evidence_id"]]
    out["_returned_ids"] = returned
    return out


# --------------------------------------------------------- read_product_context
class ReadProductContextInput(BaseModel):
    snapshot_id: str = Field(..., description="The snapshot_id given in the task. Other snapshots are refused.")
    product_ids: list[int] = Field(..., description="Product ids to read historical context for.")


class ReadProductContextTool(_SnapshotTool):
    name: str = "read_product_context"
    description: str = (
        "Reads historical (batch, assignment 1) product context saved in the snapshot: product name, category, "
        "list price, historical paid revenue in ILS, historical rating, and recent clean review texts - each with "
        "source and evidence_id. Historical data is separate from the stream and must not be added to it.")
    args_schema: type[BaseModel] = ReadProductContextInput
    max_usage_count: int | None = MAX_CALLS_PER_TOOL

    def _run(self, snapshot_id: str, product_ids: list[int]) -> str:
        params = {"snapshot_id": snapshot_id, "product_ids": product_ids}
        return self._guarded(params, lambda d: read_product_context_rows(d, product_ids))


def read_product_context_rows(data: dict[str, Any], product_ids: list[int]) -> dict[str, Any]:
    wanted = set(product_ids)
    products = [p for p in data["batch"]["products"] if p["product_id"] in wanted]
    reviews = [r for r in data["batch"]["recent_clean_reviews"] if r["product_id"] in wanted]
    missing = sorted(wanted - {p["product_id"] for p in products})
    return {"batch_version": data["batch"]["batch_version"],
            "units": {k: v for k, v in data["units"].items() if k.startswith("hist_")},
            "note": "Historical ILS revenue of PAID orders; the stream has order-event amounts in agorot "
                    "without paid status. Report them separately.",
            "products": products, "recent_clean_reviews": reviews,
            "products_without_history": missing,
            "_returned_ids": _ids(products) + _ids(reviews)}


def tools_for(snap: BoundSnapshot, log: ToolCallLog, agent: str, task: str,
              which: tuple[str, ...] = ("read_evidence", "read_product_context")) -> list[BaseTool]:
    """Fresh tool instances for one agent/task in one attempt (fresh usage counters)."""
    tools: list[BaseTool] = []
    if "read_evidence" in which:
        tools.append(ReadEvidenceTool().bind(snap, log, agent, task))
    if "read_product_context" in which:
        tools.append(ReadProductContextTool().bind(snap, log, agent, task))
    return tools
