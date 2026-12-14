from __future__ import annotations

import inspect
import gradio as gr

from agent import answer_with_refinement, read_audit_records
from evidence import (
    build_evidence_pack,
    default_stream_db,
    list_available_stream_dbs,
)

SAMPLE_QUESTIONS = [
    "מהי ההכנסה הכוללת ב-Batch לעומת ההכנסה ב-Streaming, ומה ההבדל ביניהן?",
    "הצג סיכום ביקורות והכנסות לפי מוצר ב-Batch. האם יש מוצר ללא ביקורות?",
    "מה מצב חלונות הזרם כרגע — אילו חלונות סגורים, אילו פתוחים, ומהו ה-checkpoint וה-Watermark?",
    "השווה לפי מזהה מוצר בין הנתונים ב-Batch לנתונים ב-Streaming — האם מזהי המוצרים תואמים והאם מותר לחבר את סכומי ההכנסות?",
]

RTL_HEAD = """
<script>
  document.documentElement.setAttribute('dir', 'rtl');
  document.documentElement.setAttribute('lang', 'he');
</script>
"""

CUSTOM_CSS = """
@import url('https://fonts.googleapis.com/css2?family=Heebo:wght@300;400;500;600;700;800&family=JetBrains+Mono:wght@400;500&display=swap');

html, body, .gradio-container {
    direction: rtl !important;
    text-align: right !important;
    font-family: 'Heebo', -apple-system, BlinkMacSystemFont, sans-serif !important;
}

.gradio-container {
    max-width: 1160px !important;
    margin: 0 auto !important;
    padding: 20px 24px 44px !important;
    background: #0b1120 !important;
    color: #f1f5f9 !important;
}

/* Hero Banner */
.shopil-hero {
    background: linear-gradient(135deg, #172554 0%, #1e3a8a 52%, #0f766e 100%);
    border: 1px solid rgba(148, 163, 184, 0.22);
    border-radius: 18px;
    padding: 24px 28px;
    margin-bottom: 18px;
    box-shadow: 0 14px 30px -8px rgba(0, 0, 0, 0.45);
    direction: rtl !important;
    text-align: right !important;
}

.shopil-hero-badge {
    display: inline-block;
    background: rgba(255, 255, 255, 0.14);
    border: 1px solid rgba(255, 255, 255, 0.25);
    color: #bae6fd;
    font-size: 0.8rem;
    font-weight: 600;
    padding: 4px 12px;
    border-radius: 999px;
    margin-bottom: 10px;
}

.shopil-hero h1 {
    margin: 0 0 8px 0 !important;
    font-size: 1.75rem !important;
    font-weight: 800 !important;
    color: #ffffff !important;
    line-height: 1.3 !important;
    direction: rtl !important;
    text-align: right !important;
}

.shopil-hero p {
    margin: 0 !important;
    font-size: 0.98rem !important;
    color: #e2e8f0 !important;
    line-height: 1.65 !important;
    direction: rtl !important;
    text-align: right !important;
}

.shopil-pills {
    display: flex;
    flex-wrap: wrap;
    gap: 8px;
    margin-top: 14px;
    direction: rtl !important;
}

.shopil-pill {
    background: rgba(11, 17, 32, 0.45);
    border: 1px solid rgba(186, 230, 253, 0.25);
    color: #f0f9ff;
    font-size: 0.82rem;
    font-weight: 500;
    padding: 5px 12px;
    border-radius: 9px;
}

/* Control bar */
.db-control-bar {
    background: #131c31 !important;
    border: 1px solid #1e293b !important;
    border-radius: 14px !important;
    padding: 12px 16px !important;
    margin-bottom: 16px !important;
    align-items: center !important;
    direction: rtl !important;
}

.db-control-bar label, .db-control-bar span {
    direction: rtl !important;
    text-align: right !important;
}

/* Tabs */
.tabs > .tab-nav {
    background: #131c31 !important;
    border: 1px solid #1e293b !important;
    border-radius: 14px !important;
    padding: 6px !important;
    gap: 8px !important;
    margin-bottom: 14px !important;
    direction: rtl !important;
    justify-content: flex-start !important;
}

.tabs > .tab-nav > button {
    border-radius: 10px !important;
    font-weight: 600 !important;
    font-size: 0.95rem !important;
    padding: 9px 18px !important;
    border: none !important;
    color: #94a3b8 !important;
    background: transparent !important;
    transition: all 0.15s ease !important;
}

.tabs > .tab-nav > button.selected {
    background: linear-gradient(135deg, #2563eb, #1d4ed8) !important;
    color: #ffffff !important;
    box-shadow: 0 4px 12px rgba(37, 99, 235, 0.35) !important;
}

/* Chatbot container & RTL text flow */
.chatbot, [data-testid="chatbot"] {
    background: #131c31 !important;
    border: 1px solid #1e293b !important;
    border-radius: 16px !important;
    box-shadow: 0 8px 24px rgba(0, 0, 0, 0.25) !important;
    direction: rtl !important;
}

.chatbot .message,
[data-testid="chatbot"] .message,
.chatbot .prose,
.chatbot .md,
.chatbot p,
.chatbot li,
.chatbot h1,
.chatbot h2,
.chatbot h3,
.chatbot h4,
.chatbot blockquote,
.audit-markdown,
.audit-markdown p,
.audit-markdown li,
.audit-markdown h3 {
    direction: rtl !important;
    text-align: right !important;
    unicode-bidi: plaintext !important;
    font-family: 'Heebo', sans-serif !important;
}

.chatbot .message {
    font-size: 0.98rem !important;
    line-height: 1.7 !important;
    border-radius: 15px !important;
    padding: 14px 18px !important;
}

.chatbot .message.user, [data-testid="chatbot"] .message.user {
    background: linear-gradient(135deg, #1d4ed8, #2563eb) !important;
    border: 1px solid #3b82f6 !important;
    color: #ffffff !important;
}

.chatbot .message.user * {
    color: #ffffff !important;
}

.chatbot .message.bot, [data-testid="chatbot"] .message.bot {
    background: #18233c !important;
    border: 1px solid #293757 !important;
    color: #f1f5f9 !important;
}

.chatbot h3, .audit-markdown h3 {
    color: #60a5fa !important;
    font-weight: 700 !important;
    font-size: 1.12rem !important;
    margin-top: 14px !important;
    margin-bottom: 6px !important;
}

.chatbot ul, .chatbot ol, .audit-markdown ul {
    padding-right: 22px !important;
    padding-left: 0 !important;
    margin: 6px 0 !important;
}

.chatbot hr, .audit-markdown hr {
    border-color: #293757 !important;
    margin: 12px 0 !important;
}

/* Tables inside bot answers */
.chatbot table {
    width: 100% !important;
    border-collapse: collapse !important;
    margin: 12px 0 !important;
    direction: rtl !important;
    font-size: 0.92rem !important;
    background: #0f172a !important;
    border-radius: 10px !important;
    overflow: hidden !important;
}

.chatbot th {
    background: #1e3a8a !important;
    color: #ffffff !important;
    font-weight: 700 !important;
    padding: 9px 12px !important;
    text-align: right !important;
    border: 1px solid #293757 !important;
}

.chatbot td {
    padding: 8px 12px !important;
    text-align: right !important;
    border: 1px solid #293757 !important;
    color: #e2e8f0 !important;
}

.chatbot tr:nth-child(even) td {
    background: #131c31 !important;
}

/* Keep technical IDs, paths, dates & JSON crisp LTR inline */
code, pre, .cm-editor {
    font-family: 'JetBrains Mono', monospace !important;
    direction: ltr !important;
    unicode-bidi: isolate !important;
}

.chatbot code, .audit-markdown code {
    background: rgba(15, 23, 42, 0.85) !important;
    border: 1px solid #334155 !important;
    color: #7dd3fc !important;
    padding: 2px 7px !important;
    border-radius: 6px !important;
    font-size: 0.86em !important;
}

/* Input box & Buttons */
textarea, input[type="text"] {
    direction: rtl !important;
    text-align: right !important;
    font-family: 'Heebo', sans-serif !important;
    font-size: 1rem !important;
    background: #131c31 !important;
    border: 1px solid #334155 !important;
    color: #f8fafc !important;
    border-radius: 12px !important;
}

button.primary {
    background: linear-gradient(135deg, #2563eb 0%, #1d4ed8 100%) !important;
    border: 1px solid #3b82f6 !important;
    color: #ffffff !important;
    font-weight: 700 !important;
    font-size: 0.98rem !important;
    border-radius: 12px !important;
    box-shadow: 0 4px 14px rgba(37, 99, 235, 0.35) !important;
    transition: transform 0.12s ease, box-shadow 0.15s ease !important;
}

button.primary:hover {
    transform: translateY(-1px);
    box-shadow: 0 6px 18px rgba(37, 99, 235, 0.5) !important;
}

button.secondary {
    background: #1e293b !important;
    border: 1px solid #334155 !important;
    color: #e2e8f0 !important;
    font-weight: 600 !important;
    border-radius: 12px !important;
}

button.secondary:hover {
    background: #283548 !important;
}

/* Sample Questions Box */
.examples-holder, [data-testid="examples"] {
    margin-top: 12px !important;
    background: #131c31 !important;
    border: 1px solid #1e293b !important;
    border-radius: 14px !important;
    padding: 12px 16px !important;
    direction: rtl !important;
    text-align: right !important;
}

.examples-holder table, [data-testid="examples"] table {
    direction: rtl !important;
    text-align: right !important;
}

.examples-holder td, [data-testid="examples"] td {
    direction: rtl !important;
    text-align: right !important;
    font-size: 0.93rem !important;
    padding: 9px 12px !important;
    color: #e2e8f0 !important;
}

/* Audit log card */
.audit-markdown {
    background: #131c31 !important;
    border: 1px solid #1e293b !important;
    border-radius: 16px !important;
    padding: 20px 24px !important;
    line-height: 1.7 !important;
    color: #f1f5f9 !important;
}
"""


def refresh_dbs():
    dbs = list_available_stream_dbs()
    val = default_stream_db()
    return gr.Dropdown(choices=dbs, value=val)


def format_audit_markdown() -> str:
    records = read_audit_records(limit=15)
    if not records:
        return "עדיין לא נרשמו רשומות ביומן הבדיקה (`eval_audit_log.jsonl`). שאל שאלה בלשונית השיחה כדי להתחיל."

    blocks = []
    for rec in records:
        status = rec.get("terminal_status")
        status_badge = "✅ אושר (`approved`)" if status == "approved" else f"⚠️ `{status}`"
        header = (
            f"### {status_badge} | צילום מצב `{rec.get('snapshot_id')}`\n"
            f"- **מועד צילום מצב:** `{rec.get('captured_at_utc')}` | "
            f"**DB זרם:** `{rec.get('stream_db')}`\n"
            f"- **Checkpoint:** `{rec.get('checkpoint')}` | "
            f"**Watermark:** `{rec.get('watermark_utc')}`\n"
            f"- **שאלת המשתמש:** **{rec.get('question')}**\n"
        )
        attempt_lines = []
        for att in rec.get("attempts", []):
            verdict = "אושר (`True`)" if att.get("is_acceptable") else "נדחה (`False`)"
            attempt_lines.append(
                f"  - **ניסיון {att.get('attempt')} — {verdict}:** {att.get('feedback')}\n"
                f"    > תקציר טיוטה: {att.get('draft', '')[:260]}..."
            )
        if rec.get("error"):
            attempt_lines.append(f"  - **שגיאה מתועדת:** `{rec.get('error')}`")
        blocks.append(header + "\n".join(attempt_lines))

    return "\n\n---\n\n".join(blocks)


def handle_user_message(
    user_message: str,
    chat_display: list[dict[str, str]],
    approved_history: list[dict[str, str]],
    selected_stream_db: str,
):
    question = (user_message or "").strip()
    if not question:
        return "", chat_display, approved_history, "", format_audit_markdown()

    try:
        evidence = build_evidence_pack(question=question, stream_db_rel_path=selected_stream_db)
    except Exception as exc:
        err_msg = f"שגיאה בבניית חבילת הראיות: {exc}"
        chat_display = chat_display + [
            {"role": "user", "content": question},
            {"role": "assistant", "content": err_msg},
        ]
        return "", chat_display, approved_history, err_msg, format_audit_markdown()

    result = answer_with_refinement(
        question=question,
        evidence=evidence,
        approved_history=approved_history,
    )

    status_icon = "✅" if result["status"] == "approved" else "⚠️"
    meta_footer = (
        f"\n\n---\n"
        f"{status_icon} **מזהה צילום מצב:** `{result['snapshot_id']}` | "
        f"**מועד:** `{result['captured_at_utc']}` | "
        f"**Checkpoint:** `{result['checkpoint']}` | "
        f"**Watermark:** `{result['watermark_utc']}` | "
        f"**אימות:** {len(result['attempts'])}/3 (`{result['status']}`)"
    )
    rendered_reply = result["final_answer"] + meta_footer

    chat_display = chat_display + [
        {"role": "user", "content": question},
        {"role": "assistant", "content": rendered_reply},
    ]

    if result["status"] == "approved":
        approved_history = approved_history + [
            {"role": "user", "content": question},
            {"role": "assistant", "content": result["final_answer"]},
        ]

    return (
        "",
        chat_display,
        approved_history,
        evidence.to_prompt_json(),
        format_audit_markdown(),
    )


def clear_chat():
    return [], [], "", format_audit_markdown()


blocks_kwargs = {"title": "ShopIL — צ׳אט אנליטי מבוסס ראיות"}
blocks_params = inspect.signature(gr.Blocks.__init__).parameters
if "css" in blocks_params:
    blocks_kwargs["css"] = CUSTOM_CSS
if "head" in blocks_params:
    blocks_kwargs["head"] = RTL_HEAD

with gr.Blocks(**blocks_kwargs) as demo:
    # Fallback style + RTL injector guaranteed to apply in all Gradio versions
    gr.HTML(
        f"""
        <style>{CUSTOM_CSS}</style>
        <div class="shopil-hero">
            <div class="shopil-hero-badge">ShopIL Analytics • חלק ג׳ • Generator &amp; Evaluator</div>
            <h1>עוזר אנליטי מבוסס ראיות לנתוני ShopIL</h1>
            <p>
                תשאול מבוקר המשלב נתוני היסטוריה (<b>DuckDB Batch</b>) ונתוני זמן-אמת (<b>SQLite Streaming</b>).
                לכל שאלה נוצרת חבילת ראיות קבועה (<code>EvidencePack</code>), וכל תשובה עוברת אימות מול מעריך מובנה לפני הצגתה.
            </p>
            <div class="shopil-pills">
                <span class="shopil-pill">📊 Batch: שקלים (₪) • הזמנות paid בלבד</span>
                <span class="shopil-pill">⚡ Streaming: אגורות (cents) • חלונות סגורים ופתוחים</span>
                <span class="shopil-pill">🛡️ אימות Pydantic אוטומטי (עד 3 ניסיונות)</span>
            </div>
        </div>
        """
    )

    approved_state = gr.State([])

    with gr.Row(elem_classes=["db-control-bar"]):
        db_dropdown = gr.Dropdown(
            label="מקור נתוני הזרם הפעיל (SQLite — חלק ב׳)",
            choices=list_available_stream_dbs(),
            value=default_stream_db(),
            scale=5,
        )
        refresh_btn = gr.Button("🔄 רענן מסדי זרם", variant="secondary", scale=1)

    with gr.Tabs():
        with gr.Tab("💬 שיחה עם המערכת"):
            chatbot = gr.Chatbot(
                height=480,
                label="היסטוריית שיחה מאומתת",
                show_label=False,
            )
            with gr.Row():
                msg_box = gr.Textbox(
                    placeholder="הקלד כאן שאלה בעברית על הכנסות Batch, חלונות Streaming, ביקורות מוצרים או התראות...",
                    label="שאלת המשתמש",
                    show_label=False,
                    scale=6,
                )
                send_btn = gr.Button("שלח שאלה ✨", variant="primary", scale=1)
                clear_btn = gr.Button("🗑️ נקה", variant="secondary", scale=1)

            gr.Examples(
                examples=SAMPLE_QUESTIONS,
                inputs=msg_box,
                label="💡 שאלות מוכנות לבדיקה (לחץ לבחירה)",
            )

        with gr.Tab("📦 חבילת הראיות (EvidencePack)"):
            gr.Markdown("חבילת הראיות הקבועה (`JSON`) שנשלחה ליוצר ולמעריך עבור השאלה האחרונה:")
            evidence_view = gr.Code(
                label="EvidencePack JSON",
                language="json",
            )

        with gr.Tab("📋 יומן בדיקה וטיוטות (Audit Log)"):
            with gr.Row():
                audit_refresh_btn = gr.Button("🔄 רענן יומן בדיקה", variant="secondary")
            audit_view = gr.Markdown(
                value=format_audit_markdown(),
                elem_classes=["audit-markdown"],
            )

    refresh_btn.click(fn=refresh_dbs, outputs=db_dropdown)
    audit_refresh_btn.click(fn=format_audit_markdown, outputs=audit_view)

    send_btn.click(
        fn=handle_user_message,
        inputs=[msg_box, chatbot, approved_state, db_dropdown],
        outputs=[msg_box, chatbot, approved_state, evidence_view, audit_view],
    )
    msg_box.submit(
        fn=handle_user_message,
        inputs=[msg_box, chatbot, approved_state, db_dropdown],
        outputs=[msg_box, chatbot, approved_state, evidence_view, audit_view],
    )
    clear_btn.click(
        fn=clear_chat,
        outputs=[chatbot, approved_state, evidence_view, audit_view],
    )


if __name__ == "__main__":
    launch_kwargs = {"server_port": 7860, "inbrowser": True}
    launch_params = inspect.signature(demo.launch).parameters
    if "css" in launch_params and "css" not in blocks_kwargs:
        launch_kwargs["css"] = CUSTOM_CSS
    if "head" in launch_params and "head" not in blocks_kwargs:
        launch_kwargs["head"] = RTL_HEAD
    demo.launch(**launch_kwargs)
