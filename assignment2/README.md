# מטלה 2 — ShopIL: ‏Kafka, ‏Flink SQL, ‏Tumbling Windows ו־CrewAI

<div dir="rtl">

הפרויקט ממשיך את העוזר העסקי ממטלה 1. Kafka ו־Flink SQL מחליפים את `StreamEngine`. משימת Flink אחת מחשבת מדדי מוצר בחלונות של דקה ושל חמש דקות, דירוג Top‑2 והתראות ביקורות. התוצאות נקראות מ־Kafka ומושוות לפי מפתחות לקובץ הציפיות.

## תרשים

</div>

```mermaid
flowchart LR
    subgraph IN["input/ (ללא שינוי)"]
        EV["shopil_events.csv<br/>+ shopil_contract.json"]
        EXP["shopil_reference_checks.json<br/>(לבדיקה בלבד)"]
    end
    subgraph A1["מטלה 1"]
        DUCK[("DuckDB<br/>dlt + dbt")]
    end
    EV -->|"מפיק Python<br/>A → B → LATE → C"| SRC[["Kafka: source topic"]]
    subgraph FL["Flink SQL — Statement Set אחד"]
        V1["dedup + valid views"] --> W1["TUMBLE 1m"] & W5["TUMBLE 5m"]
        W1 --> T2["Top-2"] & AL["alerts"]
    end
    SRC --> V1
    W1 --> K1[["metrics_1m"]]
    W5 --> K5[["metrics_5m"]]
    T2 --> KT[["top2_1m"]]
    AL --> KA[["alerts_1m"]]
    K1 & K5 & KT & KA -->|"השוואה לפי מפתחות"| EXP
    K1 & K5 & KT & KA -->|"result_store.py<br/>next_offset באותה טרנזקציה"| SQL[("SQLite<br/>results.sqlite")]
    SQL -->|"snapshot.py<br/>JSON + sha256"| SNAP["צילום S1 / S2 / S3<br/>evidence_id, זמינות, דוח התאמה"]
    SRC -->|"ראיות מקור (LATE)"| SNAP
    DUCK -->|"הקשר היסטורי"| SNAP
    subgraph CREW["CrewAI — Process.sequential"]
        AN["Analyst"] --> AC["Actor"] --> CR["Critic"]
    end
    SNAP -->|"read_evidence<br/>read_product_context"| CREW
    CREW --> CTRL{"בקר Python<br/>עד 3 ניסיונות"}
    CTRL -->|"דחייה + משוב"| CREW
    CTRL -->|"אושר"| UI["Gradio: תצוגת מנהל<br/>+ תצוגת בדיקה"]
```

<div dir="rtl">

הסוכנים אף פעם לא קוראים את Kafka, את SQLite או את קובץ הציפיות. הם רואים רק צילום אחד, דרך שני הכלים.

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
| `crew_tools.py` | **פיתוח עצמי** | שני הכלים, `read_evidence` ו־`read_product_context` (‏`BaseTool` עם `args_schema`), כבולים לצילום אחד, ויומן קריאות |
| `shopil_crew.py` | **פיתוח עצמי** | מודלי Pydantic, שלושת הסוכנים והמשימות (`Process.sequential`), כלל ההחלטה ובקר Python של עד 3 ניסיונות |
| `app.py` | **פיתוח עצמי** | תצוגת מנהל ב־Gradio, ותצוגת בדיקה נפרדת ללוגים ולטיוטות |
| `02_ShopIL_Flink_CrewAI_HE.ipynb` | **פיתוח עצמי**, עותק עבודה של `01_Flink_Docker_HE.ipynb` | הניסוי המלא, תא אחרי תא |
| `Output/` | נוצר בזמן הריצה | ראיות לפי `run_id` |
| `ShopIL_Assignment2_Report_HE.docx` / `.pdf` | **פיתוח עצמי** | הדוח הקצר (חלק ו): סקירת החלקים, בחירות SQL, איחור לפי גודל חלון, צילום הראיות, תרומת הסוכנים ודוגמת תיקון, עם נספח תרשים ותוצאות |

## גרסאות שנבדקו

| רכיב | גרסה |
|---|---|
| Python | 3.13.12 (מנוהל ב־UV, ‏`.python-version`) |
| UV | 0.13.8 |
| CrewAI | 1.15.54 |
| Gradio | 6.34.0 |
| DuckDB (Python) | 2.0.1 |
| google-genai (דרך `crewai[google-genai]`) | 1.65.0 |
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

כמו במטלה 1, צריך מפתח אחד בלבד: `OPENAI_API_KEY` או `GEMINI_API_KEY`. הקובץ `llm_config.py` בונה ממנו `crewai.LLM`.

- מעתיקים את `.env.example` (ללא סודות) ל־`assignment2/.env` וממלאים מפתח אחד. אם הקובץ לא קיים, נעשה שימוש ב־`part-c-chat/.env` של מטלה 1.
- `.env` מוחרג מ־git, וה־hook ‏`.githooks/pre-commit` חוסם קומיט של מפתחות.
- המודל שנבדק: `gemini-flash-lite-latest`.
- **Gemini עם כלים** עובר דרך הספק המקורי של CrewAI (`crewai[google-genai]`), ולא דרך ה־endpoint התואם ל־OpenAI.
  - הסיבה: מודלי thinking של Gemini מצמידים `thought_signature` לכל קריאה לכלי. ב־endpoint התואם CrewAI משמיט את החתימה, והקריאה נכשלת ב־HTTP 400.
  - מפתח OpenAI ממשיך לעבוד כמו במטלה 1.
- הטלמטריה של CrewAI ו־OpenTelemetry כבויה.
- גבולות לקריאה בודדת: `SHOPIL_LLM_TIMEOUT` ‏(120 שניות), `SHOPIL_LLM_MAX_TOKENS` ‏(4000), ו־`SHOPIL_LLM_HTTP_RETRIES` ‏(8, המתנה מ־5 עד 60 שניות). הניסיון החוזר חל רק על 429 ו־503 זמניים.
- גבולות לקריאות פנימיות, בנפרד מלולאת המבקר:
  - `max_iter` ‏8 לכל סוכן
  - `max_execution_time` ‏300 שניות לכל סוכן
  - עד 8 קריאות לכל כלי בניסיון
  - `max_rpm` ‏12

## סדר ההפעלה (חלקים א–ה)

1. מפעילים Docker Desktop (Linux containers). אם ה־stack של הסדנה (`flink-lesson`) פעיל, עוצרים אותו קודם, כי הפורטים משותפים: 29094, ‏18081 ו־18083.
2. מתקינים תלויות (`uv sync --locked`), ממלאים `.env` (ראו "גישה למודל"), ובוחרים ב־Cursor את ה־Kernel של `assignment2/.venv`. אם מתקינים חבילה בזמן שה־Kernel פתוח, מפעילים אותו מחדש. תא 0 מדפיס את סוג ה־LLM ועוצר אם הספק המקורי של Gemini לא נטען.
3. פותחים את `02_ShopIL_Flink_CrewAI_HE.ipynb` ומריצים **תא אחרי תא**, בלי Run All. תא 3 מעלה את ה־stack ‏(`docker compose -p shopil-flink up -d --build`) וממתין לכל ארבעת השירותים.
4. שלבי השליחה A ‏→ B ‏→ LATE ‏→ C מוגנים. כל שלב נשלח רק אחרי שהפלט האמיתי של השלב הקודם נצפה ב־Kafka ואומת מול הציפיות (המתנה עם timeout, לא `sleep`).
5. אחרי הפעלת המשימה נוצר צרכן התוצאות (סעיף 9ב). אחרי B הוא מתעדכן, ונוצר צילום **S1** (סעיף 11ב).
6. סעיף 11ג פותח בקשת CrewAI על S1 ב־thread, שממתינה במחסום בדיקה. סעיף 12 שולח LATE; סעיף 13 משחרר את המחסום ושולח C מיד, בזמן שהצוות עובד. 13ב מראה שהצרכן התעדכן ו־S1 לא השתנה, ו־13ג ממתין לתשובה וכותב את הוכחת הבידוד.
7. סעיף 16 מריץ בדיקת replay מסומנת: שורת תוצאה זהה נשלחת שוב ב־offset חדש, ואחריה צרכן חדש ממשיך מ־`next_offset`. סעיף 17 יוצר את **S2** ואת דוח ההתאמה, ו־17ב שואל עליו את הצוות.
8. סעיף 18 מריץ את בדיקות האיכות (18א–18ד).
9. בסוף מריצים את תא 99: הוא מבטל רק את משימת ה־Flink של הריצה, מוחק רק את חמשת ה־topics שלה (`shopil_<run_id>_*`), כותב `Output/runtime/<run_id>/cleanup.json` ועוצר את ה־stack. קובצי הקלט ותיקיית `Output` לא נמחקים.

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

## צוות CrewAI ותצוגת המנהל (חלק ד)

**מבנה הצוות**
- שלושה סוכנים ב־`Crew` אחד עם `Process.sequential`: אנליסט ← מציע פעולות (Actor) ← מבקר.
- תלויות: `decision_task.context=[analysis_task]` ו־`critique_task.context=[analysis_task, decision_task]`.
- פלטים מובנים: `AnalystReport`, ‏`DecisionPlan` ו־`Evaluation`, דרך `output_pydantic`.

**הכלים**
- הכלים קוראים רק את הצילום של השאלה, ובכל קריאה מאמתים מחדש את ה־sha256 שלו.
- צילום אחר נדחה. אין SQL חופשי.
- כל קריאה נרשמת ב־`tool_calls.jsonl` עם: סוכן, משימה, כלי, פרמטרים, `snapshot_id` ומזהי השורות שהוחזרו.

**הבקר** (`shopil_crew.run_request`)
- עד 3 ניסיונות בסך הכול. אחרי דחייה עוברים לניסיון הבא הטיוטה והמשוב, על אותו צילום.
- תוכנית מאושרת רק אם המבקר אישר וגם כל בדיקות Python עברו:
  - `snapshot_id` תואם.
  - כל `evidence_id` קיים בצילום.
  - עדיפות `high` רק כשיש התראת דקה סגורה עם 3 ביקורות שליליות לפחות, בתוך הטווח שנשאל, ולהפך: מוצר עם התראה כזו חייב להיות `high`.
  - יחידות: סכום שנכתב בש"ח / ₪ אסור שיהיה שווה לערך האגורות בשורה שצוטטה (10000 אגורות ≠ "10,000 ₪").
  - התאמה: כשהטווח הוא חלון חמש הדקות והפער שונה מ־0, התוכנית חייבת לצטט את דוח ההתאמה (`REC-`) ואת אירועי המקור המאוחרים (`SRC-`).
  - האנליסט הפעיל את שני הכלים.
  - המבקר קרא ראיות בעצמו, ואם צוטטו נתוני עבר (`HIST-`) — גם את `read_product_context`.
- המשוב של דחייה עובר לניסיון הבא גם לאנליסט וגם ל־Actor.
- שגיאת מודל או פלט שלא תואם לסכמה מסיימים את הבקשה בשגיאה מתועדת.
- אחרי 3 דחיות מוצג "לא התקבלה המלצה מאושרת".
- הפלטים נשמרים ב־`Output/agents/<run_id>/<request_id>/`: ‏`request.json`, ‏`attempt_N.json`, ‏`tool_calls.jsonl` ו־`result.json`.

**הפעלת התצוגה**

</div>

```bash
uv run python app.py
```

<div dir="rtl">

פותחים את http://127.0.0.1:7862, בוחרים צילום ולוחצים "הפעלת צוות CrewAI על הצילום". לוגים וטיוטות שנדחו מופיעים בלשונית "תצוגת בדיקה".

**בדיקות:** `uv run pytest -q`. ‏`tests/test_controller.py` משתמש ב־runner מדומה, ומסומן ככזה. הסוכנים בו לא אמיתיים, אבל הכלים שהוא מפעיל אמיתיים. הוא בודק 3 דחיות, הערכה שאינה תקינה, שגיאת מודל ואת בדיקות Python.

## ניסויים (חלק ה)

הריצה הרשמית של חלק ה היא `20261222T180534Z_8cb1fd` (כל השלבים A–C, הצוות ובדיקות האיכות באותה מחברת).

| בדיקה | איפה | תוצאה | ראיות |
|---|---|---|---|
| ניסוי הזמן A / B / LATE / C | סעיפים 10–15 | כל שלב אומת מול הציפיות לפי מפתחות; LATE לא שינה את הדקה הסגורה ונכנס רק לחמש הדקות | `checks/<run_id>/phase_*_verification.json`, ‏`runtime/<run_id>/metrics_*.json` |
| S1 בזמן שהזרם מתקדם | 11ג, 13, 13ג | 14 קריאות כלים, כולן על S1; אף אחת מ־12 התוצאות שנוצרו רק אחרי C לא הוחזרה; ה־sha256 של S1 לא השתנה; C נשלח 0.5 שניות אחרי שחרור המחסום, בזמן שהצוות עבד | `checks/<run_id>/E2_S1_isolation_proof.json`, צילומים `E2_*` |
| שאלה חדשה על S2 | 17ב | ההסבר מצטט את `s017` (הזמנה של 1000 אגורות שאיחרה לדקה) ואת `s016`; ההמלצה על מוצר 5 עדיין נתמכת | `agents/<run_id>/S2-…_34e001`, ‏`E2_S2_answer_and_S1_vs_S2.png` |
| דחייה ותיקון אמיתיים | 18א | טיוטת מבחן עם "10,000 ₪" נדחתה ע"י המבקר האמיתי, וה־Actor האמיתי תיקן ל־100.00 ₪ על אותו S1 | `E3_unit_injection.json`, ‏`agents/<run_id>/S1-…_99770e`, ‏`E_gradio_rejected_then_fixed.png` |
| מידע חסר | 18ב (צילום S3) | אין דירוג מומצא ואין הכנסה 0 לחלונות `no_final_result`; הדירוג ההיסטורי (3.71) מסומן `batch` | `E3_missing_info.json`, ‏`E3_missing_info.png` |
| גבולות הבקר — **MOCK** | 18ג | 3 דחיות → `no_approved_recommendation`; הערכה לא תקינה → `error`; בשניהם לא מוצגת תשובה | `E3_controller_limits_MOCK.json` (runner בשם `MOCK_*`) |
| בדיקה ידנית | 18ד | שתי התשובות המאושרות (S1, ‏S2) הושוו שורה מול שורה לראיות | `E3_manual_review_S1.json`, ‏`E3_manual_review_S2.json` |

**ריצות שלא הצליחו נשמרו כראיות**, ולא נמחקו:
- `S1-…_f7cbcd` (18א): המבקר **אישר** את טיוטת ה־"10,000 ₪". בדיקת היחידות ב־Python דחתה אותה, וה־Actor תיקן בניסיון 2. צילום: `E3_unit_injection_critic_missed.png`.
- `S1-…_11fdfd` (18א) ו־`S3-…_910ca5` (18ב): הספק החזיר תשובה ריקה — שגיאת מודל מתועדת, והבקשה הסתיימה ב־`error`.
- `S1-…_b4836b` (18א) ו־`S3-…_9cf3f1` (18ב): הבקשה נקטעה באמצע ניסיון 1 (אין `result.json`).
- `S2-…_6a915f` (17ב): אושרה, אבל ההסבר תלה את הפער ב־`no_final_result`. בעקבותיה נוספו כלל ההתאמה ובדיקת Python, והשאלה הורצה שוב (`_34e001`).
- `S3-…_fd981f` (18ב): האנליסט ואחר כך המבקר דילגו על הכלים, והבקר דחה 3 פעמים. בעקבותיה המשוב עובר גם לאנליסט.

**הערות על המחברת המורצת** (`Output/notebooks/02_partE_run_…8cb1fd.executed.ipynb`):
- תא 13ב לא הורץ בריצה הזו. התוכן שלו (19 תוצאות ב־SQLite מול 7 ב־S1, ‏sha256 ללא שינוי) נמצא ב־`E2_S1_isolation_proof.json`.
- 17ב ו־18א–18ב הורצו שוב אחרי תיקוני הבקר, עם `importlib.reload(shopil_crew)`. כל הרצה היא בקשה נפרדת ב־`Output/agents`.

## איפה הראיות

כל תוצר נשמר לפי `run_id` תחת `Output/`. קובץ הציפיות נשאר ב־`input/` ולא מועתק לתוצרים.

| ריצה | חלק | מה יש בה |
|---|---|---|
| `Output/workshop/` | א | הרצת מחברת הסדנה, צילומים ותוצאת הניקוי |
| `20261222T150424Z_d6a466` | ב | הריצה הרשמית של Flink SQL |
| `20261222T155813Z_5a137c` | ג, ד | צרכן, replay, ‏S1/S2, וריצות הצוות מ־Gradio |
| `20261222T180534Z_8cb1fd` | ה | ניסוי הזמן, התרגיל המסכם ובדיקות האיכות |

| תיקייה | תוכן |
|---|---|
| `Output/runs/<run_id>/manifest.json` | שמות ה־topics, ‏Job ID, ‏sha256 של הקלט, שלבים ופעולות |
| `Output/sql/<run_id>/` | DDL, ‏views, ‏Statement Set, ‏`DESCRIBE` ו־`EXPLAIN CHANGELOG_MODE`, עם תגובת ה־Gateway לכל פקודה |
| `Output/results/<run_id>/` | פלט Kafka הגולמי, תוצאות לוגיות לכל שלב ו־`results.sqlite` |
| `Output/checks/<run_id>/` | השוואה לפי מפתחות לכל שלב, בדיקות הסרת כפילות וסינון, replay ובדיקות חלק ה |
| `Output/snapshots/<run_id>/` | הצילומים S1 / S2 / S3 (JSON לקריאה בלבד) |
| `Output/agents/<run_id>/<request_id>/` | בקשה, ניסיונות (טיוטה, הערכה, בדיקות Python), ‏`tool_calls.jsonl` ותוצאה |
| `Output/runtime/<run_id>/` | מדדי ריצה אמיתיים מ־Flink REST, ‏readiness ו־`cleanup.json` |
| `Output/batch/` | בדיקת התקינות של DuckDB ומיפוי מזהי המוצרים |
| `Output/notebooks/` | עותק מורץ של המחברת לכל ריצה רשמית |
| `Output/screenshots/` | צילומי מסך: `B_*`, ‏`C1_*` / `C2_*`, ‏`D_gradio_*`, ‏`E2_*` / `E3_*` |

</div>
