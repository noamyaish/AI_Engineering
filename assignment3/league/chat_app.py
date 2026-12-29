"""Hebrew RTL chat over the semantic layer (Gradio, section 11).

Flow: the user logs in with a demo identity (the API checks the password and
returns a 30-minute session token); the screen then lists the views that
identity may read - through the MCP server, without calling the model. Each
question runs league.chat_agent: the model calls MCP tools with the user's
token only, and the answer is shown with its evidence (view, query, tool
result, verified identity). Tokens and keys are never displayed.

Run: uv run python -m league.chat_app      (starts the API if it is not running)
Open: http://127.0.0.1:27860
"""
from __future__ import annotations

import asyncio
import json
import os
import sys

import gradio as gr
import requests

from league.app_api import start_server
from league.chat_agent import answer, display_evidence, first_error
from league.mcp_client import call

API_PORT = int(os.environ.get("A3_APP_PORT") or 28090)
API = f"http://127.0.0.1:{API_PORT}"
CHAT_PORT = int(os.environ.get("A3_CHAT_PORT") or 27860)

CSS = """
.rtl, .rtl * { direction: rtl; text-align: right; }
.evidence pre, .evidence code { direction: ltr; text-align: left; }
"""
EXAMPLES = ["הצג את הלקוחות שלי", "כמה שירותים סגר כל נציג בסניף שלי?", "מה ציון השירות ומה הרכיבים שלו?",
            "מי מוביל בליגה ומה שיעור ההשלמה?", "מה השתנה אחרי הסבב השני?"]


def login(user_id: str, password: str):
    try:
        r = requests.post(API + "/login", json={"user_id": user_id.strip(), "password": password}, timeout=10)
    except requests.ConnectionError:
        return None, "השרת של היישום אינו זמין.", gr.update()
    if r.status_code != 200:
        return None, "שם משתמש או סיסמה שגויים.", gr.update()
    body = r.json()
    token, user = body["token"], body["user"]
    views = asyncio.run(call(API, token, "list_views", {}))
    names = ", ".join(v["title"] + f" ({v['name']})" for v in views.get("views", [])) or "אין"
    scope = {k: v for k, v in user.items() if k not in ("name",)}
    status = f"מחובר/ת: **{user['name']}** · {json.dumps(scope, ensure_ascii=False)}\n\nמגשים זמינים: {names}"
    return {"token": token, "user": user, "history": []}, status, gr.update(value=[])


def ask(question: str, chat: list, state: dict | None):
    if not state:
        return chat + [{"role": "user", "content": question},
                       {"role": "assistant", "content": "יש להתחבר קודם."}], "", state
    try:
        a = asyncio.run(answer(question, API, state["token"], state["history"][-8:]))
        text = a.text or "(אין תשובה)"
        evidence = {"identity": a.identity or state["user"], "model": a.model,
                    "tool_calls": display_evidence(a.tool_calls)}
    except Exception as exc:  # the screen shows a clear failure, never invented data
        exc = first_error(exc)
        text, evidence = f"הכלי או המודל נכשלו: {type(exc).__name__}. לא מוצג נתון חלופי.", {"error": str(exc)[:300]}
    state["history"] += [{"role": "user", "content": question}, {"role": "assistant", "content": text}]
    shown = text + "\n\n<details class='evidence'><summary>ראיה: מגש, שאילתה, תוצאת כלי וזהות</summary>\n\n```json\n" \
        + json.dumps(evidence, ensure_ascii=False, indent=1, default=str) + "\n```\n</details>"
    return chat + [{"role": "user", "content": question}, {"role": "assistant", "content": shown}], "", state


def build() -> gr.Blocks:
    with gr.Blocks(title="ליגת השירות בבנק") as demo:
        state = gr.State(None)
        gr.Markdown("## ליגת השירות בבנק — צ׳אט נתונים", elem_classes="rtl")
        with gr.Row(elem_classes="rtl"):
            user_id = gr.Textbox(label="מזהה משתמש", placeholder="M101")
            password = gr.Textbox(label="סיסמה", type="password")
            login_btn = gr.Button("התחברות", variant="primary")
        status = gr.Markdown("לא מחובר/ת.", elem_classes="rtl")
        chat = gr.Chatbot(rtl=True, height=520, label="שיחה")
        question = gr.Textbox(label="שאלה", placeholder="מי מוביל בליגה?", rtl=True)
        with gr.Column(elem_classes="rtl"):
            gr.Examples(EXAMPLES, inputs=question, label="שאלות לדוגמה")
        login_btn.click(login, [user_id, password], [state, status, chat])
        question.submit(ask, [question, chat, state], [chat, question, state], concurrency_limit=4)
    return demo


def main(_argv: list[str]) -> int:
    proc = None
    try:
        requests.get(API + "/me", timeout=1)
    except requests.ConnectionError:
        proc = start_server(API_PORT)
    try:
        build().launch(server_name="127.0.0.1", server_port=CHAT_PORT, css=CSS)
    finally:
        if proc:
            proc.terminate()
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
