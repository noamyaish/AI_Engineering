"""Part D5 — the manager view (Gradio).

Manager tab:  question + Hebrew answer, asked time range, snapshot time, 1-minute and 5-minute tables
              (separately, with sources), order-amount chart from the real Flink results, alerts,
              reconciliation, limitations, and ONLY approved recommendations.
Inspection tab: every attempt, rejected drafts, Critic feedback, Python checks and the tool-call log.

Everything shown is read from the immutable snapshot (Part C2) and from Output/agents/<run_id>/... .
The recommendations are suggestions for the manager; nothing is changed in the store.

Run:  uv run python app.py      (then open http://127.0.0.1:7862)
"""

from __future__ import annotations

import html
import json
import sqlite3
from pathlib import Path
from typing import Any

import gradio as gr
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

import shopil_crew  # noqa: E402
from crew_tools import BoundSnapshot  # noqa: E402
from shopil_flink import OUTPUT  # noqa: E402

PRIORITY_HE = {"high": "עדיפות גבוהה", "follow_up": "מעקב"}

CSS = """
.gradio-container { direction: rtl; text-align: right; font-family: Arial, sans-serif; max-width: 1200px !important; }
.sh-card { direction: rtl; text-align: right; background: #f4f8fc; border: 1px solid #a9bfd2; border-radius: 12px;
           padding: 14px 18px; margin: 8px 0; color: #10243a; line-height: 1.7; }
.sh-card h3 { margin: 0 0 6px; color: #075a70; }
.sh-card b, .sh-card strong, .sh-card li, .sh-card span { color: #10243a !important; }
.sh-note { color: #c9d4df; font-size: 13px; margin: 4px 2px 12px; }
.sh-rec { border-right: 6px solid #0c7a43; }
.sh-rec.high { border-right-color: #b42318; }
.sh-warn { background: #fff7e6; border-color: #e0a040; }
.sh-err { background: #fdecec; border-color: #d05050; }
.sh-ids { direction: ltr; text-align: left; font-family: monospace; font-size: 12px; color: #355; }
table { direction: ltr; }
"""


# ------------------------------------------------------------------ discovery
def snapshot_choices() -> list[tuple[str, str]]:
    """(label, value) for every indexed snapshot of every run; value = '<results.sqlite>|<snapshot_id>'."""
    out: list[tuple[str, str]] = []
    for db in sorted((OUTPUT / "results").glob("*/results.sqlite"), reverse=True):
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        try:
            rows = con.execute("SELECT snapshot_id, label, question, run_id FROM snapshots ORDER BY captured_at_utc").fetchall()
        except sqlite3.OperationalError:
            rows = []
        finally:
            con.close()
        for sid, label, question, run_id in rows:
            out.append((f"{label} · {run_id} · {question[:60]}", f"{db}|{sid}"))
    return out


def saved_results(run_id: str, snapshot_id: str) -> list[Path]:
    return sorted((OUTPUT / "agents" / run_id).glob(f"{snapshot_id}__*/result.json"), reverse=True)


# ------------------------------------------------------------------ rendering helpers
def _card(title: str, body: str, cls: str = "") -> str:
    return f'<div class="sh-card {cls}"><h3>{html.escape(title)}</h3>{body}</div>'


def _ids(ids: list[str]) -> str:
    return f'<div class="sh-ids">evidence: {html.escape(", ".join(ids))}</div>'


def _hhmm(ts: str | None) -> str:
    return ts[11:16] if ts else ""


def _stream_df(snap: dict[str, Any], family: str) -> pd.DataFrame:
    rows = []
    for r in snap["stream_results"]:
        if r["result_type"] != family:
            continue
        row = {"חלון": f"{_hhmm(r['window_start'])}–{_hhmm(r['window_end'])}", "מוצר": r["product_id"],
               "הזמנות": r.get("order_count"), "סכום (אגורות)": r.get("order_amount_cents"),
               "ביקורות": r.get("review_count"), "שליליות": r.get("negative_review_count"),
               "דירוג ממוצע": r.get("avg_rating"), "% שליליות": r.get("negative_review_pct")}
        if family == "top2_1m":
            row["דירוג Top-2"] = r.get("rank")
        if family == "alerts_1m":
            row["סף"] = r.get("negative_review_threshold")
        row["מקור"] = "Flink SQL → Kafka → SQLite"
        row["evidence_id"] = r["evidence_id"]
        rows.append(row)
    return pd.DataFrame(rows)


def _missing_df(snap: dict[str, Any]) -> pd.DataFrame:
    rows = [{"משפחה": a["result_type"], "חלון": f"{_hhmm(a['window_start'])}–{_hhmm(a['window_end'])}",
             "מוצר": a["product_id"], "מצב": a["status"], "evidence_id": a["evidence_id"]}
            for a in snap["availability"] if a["status"] != "final"]
    return pd.DataFrame(rows)


def _chart(snap: dict[str, Any]):
    fig, axes = plt.subplots(1, 2, figsize=(11, 3.6), gridspec_kw={"width_ratios": [3, 1]})
    colors = {5: "#2a6fdb", 6: "#e07b39", 7: "#3aa676", 8: "#8e5cc8"}
    for ax, family, title in [(axes[0], "metrics_1m", "Order amount per 1-minute window (agorot)"),
                              (axes[1], "metrics_5m", "Per 5-minute window (agorot)")]:
        rows = [r for r in snap["stream_results"] if r["result_type"] == family]
        if not rows:
            ax.text(0.5, 0.5, "no_final_result", ha="center", va="center", color="#777")
            ax.set_axis_off()
            ax.set_title(title, fontsize=10)
            continue
        df = pd.DataFrame(rows)
        df["w"] = df["window_start"].str[11:16]
        pivot = df.pivot_table(index="w", columns="product_id", values="order_amount_cents", aggfunc="sum").fillna(0)
        bottom = None
        for pid in pivot.columns:
            ax.bar(pivot.index, pivot[pid], bottom=bottom, label=f"product {pid}", color=colors.get(pid, "#999"))
            bottom = pivot[pid] if bottom is None else bottom + pivot[pid]
        ax.set_title(title, fontsize=10)
        ax.spines[["top", "right"]].set_visible(False)
        ax.margins(y=0.08)
    handles = [plt.Rectangle((0, 0), 1, 1, color=c) for c in colors.values()]
    fig.legend(handles, [f"product {p}" for p in colors], loc="lower center", ncol=4, frameon=False, fontsize=9)
    fig.tight_layout(rect=(0, 0.08, 1, 1))
    return fig


def _reconciliation_html(snap: dict[str, Any]) -> str:
    rec = snap["reconciliation"][0]
    if rec["status"] != "available":
        return _card("דוח התאמה: דקות מול חמש דקות", html.escape(rec.get("reason_he", "לא זמין")), "sh-warn")
    t = rec["total"]
    body = (f"סכום הדקות הסגורות: <b>{t['closed_minutes_amount_cents']:,}</b> אגורות · "
            f"סכום חמש הדקות: <b>{t['five_minute_amount_cents']:,}</b> אגורות · "
            f"הפרש: <b>{t['diff_amount_cents']:,}</b> אגורות"
            f"<br>רשומות LATE שנקראו מ־Kafka: "
            + ", ".join(f"{html.escape(r['event_id'])} (מוצר {r['product_id']}, {_hhmm(r['event_time'])}, "
                        f"offset {r['kafka_offset']})" for r in rec["late_source_records"])
            + _ids([t["evidence_id"]] + [r["evidence_id"] for r in rec["late_source_records"]]
                   + [rec["b_closure_documentation"]["evidence_id"]]))
    return _card("דוח התאמה: דקות מול חמש דקות (SQL על התוצאות)", body)


def _header_html(snap: dict[str, Any], sha: str) -> str:
    i = snap["identity"]
    body = (f"<b>שאלה:</b> {html.escape(i['question'])}<br>"
            f"<b>טווח הזמן שנבחר:</b> {i['time_range']['start']} – {i['time_range']['end']} (UTC, [start, end))<br>"
            f"<b>מועד הצילום:</b> {i['captured_at_utc']}<br>"
            f"<b>run_id:</b> {i['run_id']} · <b>snapshot_id:</b> {i['snapshot_id']}<br>"
            f"<b>גרסת נתוני העבר:</b> DuckDB load {i['batch_version'].get('last_dlt_load_id')}"
            f'<div class="sh-ids">sha256 {sha}</div>')
    return _card("צילום הראיות", body)


def _limitations_html(snap: dict[str, Any], result: dict[str, Any] | None) -> str:
    items = list(snap["semantic_rules_he"])
    if result and result.get("attempts"):
        last = [a for a in result["attempts"] if a.get("analyst_report")]
        if last:
            items += last[-1]["analyst_report"]["limitations"]
    return _card("מקורות ומגבלות", "<ul>" + "".join(f"<li>{html.escape(x)}</li>" for x in items) + "</ul>", "sh-warn")


def _answer_html(result: dict[str, Any] | None) -> str:
    if result is None:
        return _card("תשובה", "עדיין לא הופעל צוות הסוכנים על הצילום הזה. לחצו \"הפעלת צוות CrewAI\".", "sh-warn")
    if result["status"] != "approved":
        return _card("לא התקבלה המלצה מאושרת", html.escape(result.get("message_he", result["status"]))
                     + f"<br>ניסיונות: {result['attempt_count']}. הטיוטות והמשוב מופיעים בלשונית הבדיקה.",
                     "sh-err")
    plan = result["approved_plan"]
    out = _card("תשובה מאושרת (אושרה ע\"י המבקר ובדיקות Python)",
                html.escape(plan["summary_he"])
                + f'<div class="sh-ids">request {result["request_id"]} · attempt {result["approved_attempt"]}</div>')
    for r in plan["recommendations"]:
        out += (f'<div class="sh-card sh-rec {r["priority"]}"><h3>מוצר {r["product_id"]} · '
                f'{PRIORITY_HE.get(r["priority"], r["priority"])}</h3>'
                f'<b>פעולה מוצעת:</b> {html.escape(r["action"])}<br>'
                f'<b>נימוק:</b> {html.escape(r["rationale"])}<br>'
                f'<b>מה עדיין חסר:</b> {html.escape(r["still_missing"])}{_ids(r["evidence_ids"])}</div>')
    out += '<div class="sh-note">ההמלצות הן הצעות למנהל; לא מתבצע שינוי בחנות.</div>'
    return out


def _inspection(result: dict[str, Any] | None) -> tuple[pd.DataFrame, pd.DataFrame, dict]:
    if result is None:
        return pd.DataFrame(), pd.DataFrame(), {}
    attempts = pd.DataFrame([{
        "ניסיון": a["attempt"], "מצב": a["status"], "מקור הטיוטה": a.get("plan_source", ""),
        "is_acceptable": (a.get("evaluation") or {}).get("is_acceptable"),
        "משוב המבקר": (a.get("evaluation") or {}).get("feedback", a.get("error", "")),
        "בדיקות Python": "; ".join((a.get("python_checks") or {}).get("problems", [])) or "OK",
        "ראיות שהמבקר קרא": ", ".join((a.get("evaluation") or {}).get("checked_evidence_ids", [])),
    } for a in result["attempts"]])
    calls = pd.DataFrame([{
        "ניסיון": c["attempt"], "סוכן": c["agent"], "משימה": c["task"], "כלי": c["tool"], "מצב": c["status"],
        "פרמטרים": json.dumps(c["params"], ensure_ascii=False), "snapshot_id": c["params"].get("snapshot_id"),
        "מזהים שהוחזרו": ", ".join(c["returned_evidence_ids"]),
    } for a in result["attempts"] for c in a.get("tool_calls", [])])
    drafts = {f"attempt_{a['attempt']}": {"status": a["status"], "decision_plan": a.get("decision_plan"),
                                          "evaluation": a.get("evaluation"), "analyst_report": a.get("analyst_report")}
              for a in result["attempts"]}
    return attempts, calls, {"request": {k: result[k] for k in ("request_id", "label", "status", "attempt_runner",
                                                                 "model", "limits", "injected_first_plan")},
                             "attempts": drafts}


# ------------------------------------------------------------------ callbacks
def _load(choice: str):
    db, sid = choice.split("|", 1)
    bound = BoundSnapshot(Path(db), sid)
    return bound, bound.load()


def show(choice: str, result_path: str | None = None):
    if not choice:
        return [gr.update()] * 13
    bound, snap = _load(choice)
    files = saved_results(snap["identity"]["run_id"], bound.snapshot_id)
    path = Path(result_path) if result_path else (files[0] if files else None)
    result = json.loads(path.read_text(encoding="utf-8")) if path else None
    attempts, calls, drafts = _inspection(result)
    return (_header_html(snap, bound.sha256), _answer_html(result), _stream_df(snap, "metrics_1m"),
            _stream_df(snap, "metrics_5m"), _chart(snap), _stream_df(snap, "alerts_1m"),
            _stream_df(snap, "top2_1m"), _missing_df(snap), _reconciliation_html(snap),
            _limitations_html(snap, result), attempts, calls, drafts)


def request_choices(choice: str) -> list[tuple[str, str]]:
    """Saved agent requests for the chosen snapshot, newest first (label · status · start time)."""
    if not choice:
        return []
    db, sid = choice.split("|", 1)
    bound = BoundSnapshot(Path(db), sid)
    out = []
    for path in saved_results(bound.load()["identity"]["run_id"], sid):
        r = json.loads(path.read_text(encoding="utf-8"))
        out.append((f"{r.get('label') or 'request'} · {r['status']} · {r['attempt_count']} attempts · "
                    f"{r['started_at_utc'][11:19]} UTC", str(path)))
    return out


def refresh_requests(choice: str, select: str | None = None):
    opts = request_choices(choice)
    value = select if select else (opts[0][1] if opts else None)
    return gr.update(choices=opts, value=value)


def run_team(choice: str):
    if not choice:
        return gr.update()
    db, sid = choice.split("|", 1)
    result = shopil_crew.run_request(Path(db), sid, label="gradio")
    return refresh_requests(choice, str(Path(result["out_dir"]) / "result.json"))


def build_app() -> gr.Blocks:
    choices = snapshot_choices()
    with gr.Blocks(title="ShopIL — צוות סוכנים") as demo:
        gr.Markdown("# ShopIL — צוות סוכנים לניתוח החנות ולהמלצות תפעוליות\n"
                    "Flink SQL מחשב את המספרים; Analyst → Actor → Critic מסבירים וממליצים מתוך צילום ראיות קבוע.")
        with gr.Row():
            pick = gr.Dropdown(choices=choices, value=choices[-1][1] if choices else None,
                               label="צילום ראיות (שאלה)", scale=4)
            run_btn = gr.Button("הפעלת צוות CrewAI על הצילום", variant="primary", scale=1)
        req = gr.Dropdown(choices=[], label="בקשה שמורה לצוות על הצילום הזה (החדשה ביותר למעלה)")
        header = gr.HTML()
        with gr.Tabs():
            with gr.Tab("תצוגת מנהל"):
                answer = gr.HTML()
                gr.Markdown("### חלונות של דקה (סגורים)")
                m1 = gr.Dataframe(interactive=False)
                gr.Markdown("### חלונות של חמש דקות")
                m5 = gr.Dataframe(interactive=False)
                chart = gr.Plot(label="סכומי הזמנות מהתוצאות בפועל")
                with gr.Row():
                    with gr.Column():
                        gr.Markdown("### התראות")
                        alerts = gr.Dataframe(interactive=False)
                    with gr.Column():
                        gr.Markdown("### Top‑2 לפי דקה")
                        top2 = gr.Dataframe(interactive=False)
                gr.Markdown("### חלונות ללא תוצאה סופית (אינם אפס)")
                missing = gr.Dataframe(interactive=False)
                recon = gr.HTML()
                limits = gr.HTML()
            with gr.Tab("תצוגת בדיקה (לוגים וטיוטות)"):
                gr.Markdown("### ניסיונות")
                attempts = gr.Dataframe(interactive=False, wrap=True)
                gr.Markdown("### יומן קריאות לכלים")
                calls = gr.Dataframe(interactive=False, wrap=True)
                gr.Markdown("### טיוטות, משוב ודוחות האנליסט")
                drafts = gr.JSON()
        outputs = [header, answer, m1, m5, chart, alerts, top2, missing, recon, limits, attempts, calls, drafts]
        pick.change(refresh_requests, inputs=pick, outputs=req).then(show, inputs=[pick, req], outputs=outputs)
        req.change(show, inputs=[pick, req], outputs=outputs)
        run_btn.click(run_team, inputs=pick, outputs=req).then(show, inputs=[pick, req], outputs=outputs)
        demo.load(refresh_requests, inputs=pick, outputs=req).then(show, inputs=[pick, req], outputs=outputs)
    return demo


if __name__ == "__main__":
    build_app().launch(server_name="127.0.0.1", server_port=7862, css=CSS)
