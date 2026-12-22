# מטלה 2 — ShopIL: ‏Kafka, ‏Flink SQL, ‏Tumbling Windows ו־CrewAI

<div dir="rtl">

הפרויקט ממשיך את העוזר העסקי ממטלה 1. Kafka ו־Flink SQL מחליפים את `StreamEngine`. משימת Flink אחת מחשבת מדדי מוצר בחלונות של דקה ושל חמש דקות, דירוג Top‑2 והתראות ביקורות. התוצאות נקראות מ־Kafka ומושוות לפי מפתחות לקובץ הציפיות.

> המסמך עדיין בבנייה. הסעיפים על CrewAI ו־Gradio יתווספו בהמשך העבודה.

## קבצים

| קובץ / תיקייה | מקור | תפקיד |
|---|---|---|
| `input/` | חבילת המטלה, ללא שינוי | הקלט, החוזה וקובץ הציפיות (לבדיקה בלבד) |
| `docker-compose.yml`, `Dockerfile.flink`, `Dockerfile.flink.dockerignore` | הועתקו מסדנת `flink_workshop` | ארבעת השירותים המקומיים. שוּנה רק שם הפרויקט ל־`shopil-flink` |
| `shopil_flink.py` | **פיתוח עצמי**, על בסיס `docker_flink.py` של הסדנה | מפיק ShopIL, ‏`sql()` מורחב, חמישה topics, ‏Statement Set, קריאת התוצאות, השוואה לפי מפתחות, מדדי ריצה וניקוי |
| `llm_config.py`, `.env.example` | **פיתוח עצמי** | גישה למודל עבור CrewAI, באותו חיבור כמו במטלה 1 |
| `batch_context.py` | **פיתוח עצמי** | המשכיות ממטלה 1: בדיקת תקינות של DuckDB ומיפוי מזהי המוצרים |
| `result_store.py` | **פיתוח עצמי** | צרכן התוצאות: ‏Kafka ‏→ SQLite, לפי מפתח לוגי, עם `next_offset` באותה טרנזקציה |
| `snapshot.py` | **פיתוח עצמי** | צילום ראיות קבוע (JSON לקריאה בלבד ו־sha256), ‏`evidence_id`, זמינות ודוח התאמה ב־SQL |
| `tests/` | **פיתוח עצמי** | בדיקות pytest לצרכן ולצילום (`uv run pytest`) |
| `02_ShopIL_Flink_CrewAI_HE.ipynb` | **פיתוח עצמי**, עותק עבודה של `01_Flink_Docker_HE.ipynb` | הניסוי המלא, תא אחרי תא |
| `Output/` | נוצר בזמן הריצה | ראיות לפי `run_id` |

## גרסאות שנבדקו

| רכיב | גרסה |
|---|---|
| Python | 3.13.12 (מנוהל ב־UV, ‏`.python-version`) |
| UV | 0.13.8 |
| CrewAI | 1.15.54 |
| Gradio | 6.34.0 |
| DuckDB (Python) | 2.0.1 |
| confluent-kafka | 2.16.2 |
| pandas | 3.1.2 |
| pydantic | 2.14.4 |
| Apache Flink | 2.3.0 (`apache/flink:2.3.0-scala_2.12-java17`, ‏digest מוצמד) |
| Kafka SQL connector | 5.1.0‑2.3 (‏checksum מוצמד ב־`Dockerfile.flink`) |
| Apache Kafka | 4.1.2 (`apache/kafka:4.1.2`, ‏digest מוצמד) |
| Docker Engine | 29.9.3 |
| מערכת הפעלה שנבדקה | macOS 27.3 (Apple Silicon) |

התלויות נעולות ב־`uv.lock`. התקנה:

</div>

```bash
cd assignment2
uv sync --locked
```

<div dir="rtl">

ב־Windows: מתקינים UV לפי [ההוראות הרשמיות](https://docs.astral.sh/uv/getting-started/installation/), מריצים את אותה פקודה מתוך `assignment2`, ובוחרים ב־Cursor את ה־Kernel ‏`assignment2\.venv\Scripts\python.exe`.

## גישה למודל (CrewAI)

החיבור זהה למטלה 1: מפתח אחד בלבד, `OPENAI_API_KEY` או `GEMINI_API_KEY`. ‏Gemini עובד דרך ה־endpoint התואם ל־OpenAI. הקובץ `llm_config.py` בונה ממנו `crewai.LLM`.

- מעתיקים את `.env.example` ל־`assignment2/.env` וממלאים מפתח אחד. אם הקובץ לא קיים, נעשה שימוש ב־`part-c-chat/.env` של מטלה 1.
- `.env` מוחרג מ־git, וה־hook ‏`.githooks/pre-commit` חוסם קומיט של מפתחות.
- המודל שנבדק: `gemini-flash-lite-latest`, דרך ה־endpoint התואם ל־OpenAI. בדיקת חיבור עם `output_pydantic` הצליחה.
- הטלמטריה של CrewAI ו־OpenTelemetry כבויה.
- גבולות לקריאה בודדת: `SHOPIL_LLM_TIMEOUT` ‏(120 שניות) ו־`SHOPIL_LLM_MAX_TOKENS` ‏(4000).

## הפעלה (חלקים א–ג)

1. מפעילים Docker Desktop (Linux containers). אם ה־stack של הסדנה (`flink-lesson`) פעיל, עוצרים אותו קודם, כי הפורטים משותפים: 29094, ‏18081 ו־18083.
2. פותחים את `02_ShopIL_Flink_CrewAI_HE.ipynb` ומריצים **תא אחרי תא**, בלי Run All.
3. שלבי השליחה A ‏→ B ‏→ LATE ‏→ C מוגנים. כל שלב נשלח רק אחרי שהפלט האמיתי של השלב הקודם נצפה ב־Kafka ואומת מול הציפיות.
4. אחרי הפעלת המשימה נוצר צרכן התוצאות (סעיף 9ב). אחרי B הוא מתעדכן, ונוצר צילום **S1** (סעיף 11ב). אחרי C הוא מתעדכן שוב, ומוצג ש־S1 לא השתנה (סעיף 13ב).
5. סעיף 16 מריץ בדיקת replay מסומנת: שורת תוצאה זהה נשלחת שוב ב־offset חדש. אחריה מופעל צרכן חדש, שממשיך מ־`next_offset`. סעיף 17 יוצר את **S2** ואת דוח ההתאמה.
6. בסוף מריצים את תא הניקוי, שמבטל רק את המשימה של הריצה ומוחק רק את חמשת ה־topics שלה, ואת תא העצירה.

| שירות | כתובת |
|---|---|
| Kafka | `localhost:29094` |
| Flink Dashboard | http://127.0.0.1:18081 |
| SQL Gateway | http://127.0.0.1:18083 |

## צרכן התוצאות וצילום הראיות (חלק ג)

- **אחסון:** `Output/results/<run_id>/results.sqlite`. המפתח הלוגי הוא `run_id, result_type, window_start, window_end, product_id`.
  - חזרה זהה אינה משנה סכומים. היא רק מגדילה את `delivery_count`.
  - ערך סותר לאותו מפתח נרשם ב־`result_conflicts`, וחוסם יצירת צילום.
- **נקודת המשך:** ‏`next_offset` נשמר לכל ריצה, topic ו־partition, באותה טרנזקציה עם השורה.
- **צילום:** `Output/snapshots/<run_id>/<snapshot_id>.json`, לקריאה בלבד. ה־sha256 שלו רשום בטבלה `snapshots`, ונבדק בכל טעינה.
- **מה יש בצילום:** השאלה, הטווח, נקודות הקריאה, השורות עם `evidence_id`, זמינות לכל חלון ומוצר, היחידות, הכללים הסמנטיים, ההקשר ההיסטורי מ־DuckDB וגרסתו, ומדדי הריצה.
  - חלון או מוצר שעוד לא קיבלו תוצאה מסומנים `no_final_result`, ולא 0.
- **דוח ההתאמה:** שאילתת SQL מוגדרת (`RECONCILIATION_SQL`) על התוצאות שנצפו. היא משווה סכום של דקות סגורות מול סכום חמש הדקות.
  - הדוח מצרף את רשומות LATE שנקראו מ־topic המקור, ואת תיעוד סגירת הדקה הראשונה לפני LATE.
  - הוא זמין רק כשחלון חמש הדקות סגור.
- **קובץ הציפיות** משמש רק את בדיקות `shopil_flink.compare_phase`. הוא לעולם אינו מקור ל־SQLite, לצילום או לסוכנים.

</div>
