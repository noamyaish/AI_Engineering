from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from dotenv import load_dotenv
from openai import OpenAI
from pydantic import BaseModel, Field

from evidence import EvidencePack

load_dotenv()

AUDIT_LOG_PATH = Path(__file__).resolve().parent / "eval_audit_log.jsonl"
MAX_ATTEMPTS = 3


class Evaluation(BaseModel):
    is_acceptable: bool = Field(
        description="True ONLY if the draft answer accurately reflects the EvidencePack without hallucinating numbers, units, sources, or window states."
    )
    feedback: str = Field(
        description="Concise justification in Hebrew. If is_acceptable is False, give concrete, actionable instructions to fix every error."
    )


def _get_client_and_model() -> tuple[OpenAI, str]:
    openai_key = os.getenv("OPENAI_API_KEY", "").strip()
    gemini_key = os.getenv("GEMINI_API_KEY", "").strip()

    if openai_key:
        model = os.getenv("OPENAI_MODEL", "gpt-4o-mini").strip()
        return OpenAI(api_key=openai_key), model
    if gemini_key:
        model = os.getenv("GEMINI_MODEL", "gemini-3.8-flash").strip()
        return OpenAI(
            api_key=gemini_key,
            base_url="https://generativelanguage.googleapis.com/v1beta/openai/",
            timeout=30.0,
            max_retries=1,
        ), model

    raise RuntimeError(
        "Missing API key. Set OPENAI_API_KEY or GEMINI_API_KEY inside part-c-chat/.env"
    )


GENERATOR_SYSTEM_PROMPT = """אתה עוזר אנליטי המשיב בעברית אך ורק על בסיס חבילת הראיות (EvidencePack) המצורפת לשאלה הנוכחית.

כללי חובה מחייבים:
1. מקור ותחום זמן: ציין במפורש עבור כל נתון מאיזה מקור הוא לקוח (Batch ב-DuckDB או Streaming ב-SQLite), את שמות הטבלאות הרלוונטיות, ואת טווח הזמן (תאריכים ב-Batch או חלונות זמן ו-Watermark ב-Streaming).
2. הפרדה מוחלטת בין Batch ל-Streaming:
   - ב-Batch ההכנסות מחושבות רק מהזמנות ששולמו (paid) ונמדדות בשקלים (₪).
   - ב-Streaming ההכנסות נמדדות באגורות (cents) ואין בזרם שדה סטטוס תשלום (paid).
   - הצג תמיד את מדדי ה-Batch וה-Streaming בנפרד. לעולם אל תחבר סכומי הכנסות של Batch ושל Streaming לסכום משותף אחד.
   - אם משווים לפי מוצר (product_id), ציין במפורש שההתאמה מבוססת על מפתח product_id וכי משמעות המדדים ויחידות המדידה שונות.
3. חלונות פתוחים מול סגורים:
   - ציין תמיד את מצב החלונות: חלונות מתוך realtime_revenue / review_windows הם סגורים (סופיים), ואילו חלונות מתוך order_state / review_state הם עדיין פתוחים (זמניים ועלולים להשתנות).
4. הבחנה בין אפס (0) למידע חסר (None / NULL):
   - כאשר review_count = 0, ציין שיש 0 ביקורות ושממוצע הדירוג חסר/לא קיים (אין לכתוב ממוצע 0).
   - כאשר נתון אינו קיים בחבילת הראיות, ציין במפורש שהנתון חסר ואל תנחש.
5. עדכניות מול היסטוריית שיחה:
   - חבילת הראיות הנוכחית (snapshot_id) היא מקור האמת העדכני ביותר. אם בהיסטוריית השיחה הוזכר מוקדם יותר מצב ישן (למשל חלון פתוח שבינתיים נסגר או מספר הזמנות נמוך יותר), התבסס על הנתונים העדכניים שבחבילת הראיות הנוכחית והסבר בקצרה שהמצב התעדכן.
6. דיוק מספרי מוחלט: השתמש אך ורק במספרים המופיעים בחבילת הראיות; אל תמציא מספרים ואל תעגל בצורה שגויה.
"""


EVALUATOR_SYSTEM_PROMPT = """אתה מעריך (Evaluator) קפדן שבודק טיוטת תשובה של מודל יוצר אל מול חבילת ראיות קבועה (EvidencePack).
עליך להחזיר פלט מובנה מסוג Evaluation עם is_acceptable ו-feedback בעברית.

בדוק בקפדנות את כל הקריטריונים הבאים (דחה אם אפילו אחד מהם מופר):
1. התאמת מספרים: כל מספר בטיוטה (הכנסות, כמויות הזמנות, ביקורות, ממוצעים, checkpoint, מזהי מוצר) חייב להתאים במדויק לערכים ב-EvidencePack.
2. התאמת יחידות מדידה:
   - נתוני Batch חייבים להיות מוצגים בשקלים (₪) ורק עבור הזמנות paid.
   - נתוני Streaming חייבים להיות מוצגים באגורות (cents) (מותר להוסיף המרה לשקלים בסוגריים רק אם מוצג הערך המדויק באגורות ומוסבר שאין סטטוס paid).
   - אסור לחבר הכנסות Batch + Streaming לסכום מאוחד אחד.
3. מקורות ותחומי זמן: הטיוטה מציינת את המקור (Batch / Streaming) ואת טווח הזמן הרלוונטי.
4. מצב חלונות בזרם: אם מוזכרים נתוני זרם, הטיוטה מבחינה נכון בין חלונות סגורים (realtime_revenue / review_windows) לבין חלונות פתוחים/לא סופיים (order_state / review_state).
5. הבחנה בין 0 למידע חסר: אם מוצר הוא ללא ביקורות (review_count=0, avg_rating=null), אסור להציג דירוג ממוצע 0; יש לציין שממוצע הדירוג חסר/לא קיים.
6. רלוונטיות ומענה לשאלה: הטיוטה עונה ישירות לשאלת המשתמש על סמך הראיות הקיימות ואינה ממציאה עובדות חיצוניות.
"""


def _append_audit_record(record: dict[str, Any]) -> None:
    with AUDIT_LOG_PATH.open("a", encoding="utf-8") as f:
        f.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")


def read_audit_records(limit: int = 30) -> list[dict[str, Any]]:
    if not AUDIT_LOG_PATH.exists():
        return []
    lines = AUDIT_LOG_PATH.read_text(encoding="utf-8").splitlines()
    records = [json.loads(line) for line in lines if line.strip()]
    return list(reversed(records[-limit:]))


def answer_with_refinement(
    question: str,
    evidence: EvidencePack,
    approved_history: list[dict[str, str]],
    *,
    client: Any | None = None,
    model: str | None = None,
    on_draft: Any | None = None,
) -> dict[str, Any]:
    """
    client/model: optional injection (used by the MOCK tests in test_chat_mock_scenarios.py); default = real API from .env.
    on_draft: optional hook called after each draft (used to inject a stream event mid-answer in tests).
    Runs up to MAX_ATTEMPTS (3) of Generator -> Evaluator against the SAME immutable EvidencePack.
    Returns dict with keys:
      - status: 'approved' | 'rejected_max_attempts' | 'error'
      - final_answer: str
      - attempts: list[dict]
      - snapshot_id: str
      - captured_at_utc: str
      - checkpoint: int | None
      - watermark_utc: str | None
    """
    stream_meta = evidence.stream_data.get("stream_meta", {})
    checkpoint = stream_meta.get("checkpoint")
    watermark_utc = stream_meta.get("watermark_utc")

    audit_entry: dict[str, Any] = {
        "logged_at_utc": datetime.now(timezone.utc).isoformat(),
        "snapshot_id": evidence.snapshot_id,
        "captured_at_utc": evidence.captured_at_utc,
        "stream_db": evidence.stream_source_path,
        "checkpoint": checkpoint,
        "watermark_utc": watermark_utc,
        "question": question,
        "attempts": [],
        "terminal_status": "error",
    }

    try:
        if client is None:
            client, model = _get_client_and_model()
        audit_entry["model"] = model
    except Exception as exc:
        audit_entry["error"] = str(exc)
        _append_audit_record(audit_entry)
        return {
            "status": "error",
            "final_answer": f"שגיאת הגדרה: {exc}",
            "attempts": [],
            "snapshot_id": evidence.snapshot_id,
            "captured_at_utc": evidence.captured_at_utc,
            "checkpoint": checkpoint,
            "watermark_utc": watermark_utc,
        }

    evidence_json = evidence.to_prompt_json()
    previous_draft: str | None = None
    previous_feedback: str | None = None

    for attempt_num in range(1, MAX_ATTEMPTS + 1):
        try:
            # Build Generator messages (only approved conversation history + immutable evidence)
            gen_messages: list[dict[str, str]] = [
                {"role": "system", "content": GENERATOR_SYSTEM_PROMPT},
            ]
            for msg in approved_history[-6:]:
                gen_messages.append({"role": msg["role"], "content": msg["content"]})

            if attempt_num == 1:
                user_prompt = (
                    f"שאלת המשתמש:\n{question}\n\n"
                    f"חבילת ראיות קבועה (EvidencePack - {evidence.snapshot_id}):\n"
                    f"```json\n{evidence_json}\n```\n\n"
                    "נסח תשובה מלאה, מדויקת ומנומקת בעברית לפי כל הכללים."
                )
            else:
                user_prompt = (
                    f"שאלת המשתמש:\n{question}\n\n"
                    f"חבילת ראיות קבועה (EvidencePack - {evidence.snapshot_id}):\n"
                    f"```json\n{evidence_json}\n```\n\n"
                    f"הטיוטה הקודמת שלך (ניסיון {attempt_num - 1}):\n{previous_draft}\n\n"
                    f"משוב המעריך שדחה את הטיוטה:\n{previous_feedback}\n\n"
                    "תקן את התשובה כך שתענה במלואה על כל הערות המעריך ותתאים במדויק לחבילת הראיות."
                )
            gen_messages.append({"role": "user", "content": user_prompt})

            gen_resp = client.chat.completions.create(
                model=model,
                messages=gen_messages,
                temperature=0.1,
            )
            draft = (gen_resp.choices[0].message.content or "").strip()
            if not draft:
                raise ValueError("Generator returned an empty draft.")
            if on_draft is not None:
                on_draft(attempt_num, draft)

            # Evaluate draft against the exact same immutable EvidencePack using Pydantic
            eval_prompt = (
                f"שאלת המשתמש:\n{question}\n\n"
                f"חבילת ראיות קבועה (EvidencePack - {evidence.snapshot_id}):\n"
                f"```json\n{evidence_json}\n```\n\n"
                f"התשובה המועמדת לבדיקה (ניסיון {attempt_num}):\n{draft}"
            )
            eval_resp = client.beta.chat.completions.parse(
                model=model,
                messages=[
                    {"role": "system", "content": EVALUATOR_SYSTEM_PROMPT},
                    {"role": "user", "content": eval_prompt},
                ],
                response_format=Evaluation,
                temperature=0.0,
            )
            evaluation: Evaluation | None = eval_resp.choices[0].message.parsed
            if evaluation is None:
                raise ValueError("Evaluator failed to return a valid Evaluation schema.")

            attempt_record = {
                "attempt": attempt_num,
                "draft": draft,
                "is_acceptable": evaluation.is_acceptable,
                "feedback": evaluation.feedback,
            }
            audit_entry["attempts"].append(attempt_record)

            if evaluation.is_acceptable:
                audit_entry["terminal_status"] = "approved"
                _append_audit_record(audit_entry)
                return {
                    "status": "approved",
                    "final_answer": draft,
                    "attempts": audit_entry["attempts"],
                    "snapshot_id": evidence.snapshot_id,
                    "captured_at_utc": evidence.captured_at_utc,
                    "checkpoint": checkpoint,
                    "watermark_utc": watermark_utc,
                }

            previous_draft = draft
            previous_feedback = evaluation.feedback

        except Exception as exc:
            audit_entry["terminal_status"] = "error"
            audit_entry["error"] = f"Attempt {attempt_num}: {exc}"
            _append_audit_record(audit_entry)
            return {
                "status": "error",
                "final_answer": f"הטיפול בשאלה הופסק עקב שגיאת מערכת מתועדת (ניסיון {attempt_num}): {exc}",
                "attempts": audit_entry["attempts"],
                "snapshot_id": evidence.snapshot_id,
                "captured_at_utc": evidence.captured_at_utc,
                "checkpoint": checkpoint,
                "watermark_utc": watermark_utc,
            }

    # All 3 attempts were rejected
    audit_entry["terminal_status"] = "rejected_max_attempts"
    _append_audit_record(audit_entry)
    return {
        "status": "rejected_max_attempts",
        "final_answer": (
            f"לא התקבלה תשובה מאושרת לאחר {MAX_ATTEMPTS} ניסיונות מול המעריך. "
            f"כל הטיוטות והמשובים תועדו ביומן הבדיקה תחת מזהה צילום המצב `{evidence.snapshot_id}`."
        ),
        "attempts": audit_entry["attempts"],
        "snapshot_id": evidence.snapshot_id,
        "captured_at_utc": evidence.captured_at_utc,
        "checkpoint": checkpoint,
        "watermark_utc": watermark_utc,
    }