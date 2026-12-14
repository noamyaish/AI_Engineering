# part-c-chat — צ׳אט Generator + Evaluator מבוסס ראיות

<div dir="rtl">

## קבצים

| קובץ | תפקיד |
|---|---|
| `evidence.py` | שכבת השליפה. `build_evidence_pack(question, stream_db)` מחזיר `EvidencePack` קבוע (frozen). הוא כולל `snapshot_id`, מועד צילום, שמות טבלאות, מזהי מוצר וביקורת, יחידות, טווחי זמן, נתוני Batch מ־DuckDB (קריאה בלבד) ונתוני זרם מ־SQLite. נתוני הזרם נקראים בטרנזקציית קריאה אחת יחד עם checkpoint, Watermark ומצב החלונות. הקובץ גם בודק את ההתאמה בין המקורות: התאמת `product_id`, חפיפת `order_id`, יחידות ומשמעות התשלום. |
| `agent.py` | `Evaluation` ב־Pydantic (`is_acceptable: bool`, `feedback: str`), הנחיות היוצר והמעריך, ו־`answer_with_refinement` עם עד 3 ניסיונות. כל הניסיונות מקבלים אותה חבילת ראיות. |
| `app.py` | ממשק Gradio: שיחה, חבילת הראיות של השאלה האחרונה ויומן בדיקה |
| `eval_audit_log.jsonl` | יומן הבדיקה, נפרד מהשיחה. כל רשומה כוללת snapshot, checkpoint, Watermark, כל טיוטה, החלטה ומשוב, ומצב סיום (`approved` / `rejected_max_attempts` / `error`). |
| `test_chat_mock_scenarios.py` | בדיקות **[MOCK]**: עצירה אחרי 3 דחיות, דחייה ואז תיקון, פלט הערכה לא תקין, מוצר חסר, ואירוע שנקלט בזמן יצירת תשובה |

## הרצה

</div>

```bash
uv sync
cp .env.example .env        # OPENAI_API_KEY=... or GEMINI_API_KEY=...
uv run python app.py        # http://localhost:7860
uv run python test_chat_mock_scenarios.py
```

<div dir="rtl">

## זרימה לכל שאלה

1. `build_evidence_pack` יוצר צילום מצב חדש עם `snapshot_id`.
2. היוצר מקבל את השאלה, את החבילה ואת ההיסטוריה המאושרת (עד 6 הודעות אחרונות).
3. המעריך מקבל את השאלה, את אותה חבילה ואת הטיוטה, ומחזיר `Evaluation` (structured output).
4. אחרי דחייה, היוצר מקבל את הטיוטה, את המשוב ואת אותה חבילה. מותרים עד 3 ניסיונות בסך הכול.
5. תשובה שאושרה מוצגת עם snapshot, מועד, checkpoint ו־Watermark, ונשמרת בהיסטוריה. טיוטות שנדחו נרשמות רק ביומן.
6. שגיאה בקריאה למודל או `parsed=None` מסיימים את הטיפול במצב `error`, והשגיאה נרשמת ביומן.

</div>
