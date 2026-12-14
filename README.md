# מטלה 1 — עוזר עסקי לחנות ShopIL (Batch + Streaming + Actor/Critic)

<div dir="rtl">

הפרויקט בונה עוזר עסקי שמסביר את מצב החנות. נתוני העבר נטענים ב־Batch בעזרת dlt ו־dbt ל־DuckDB. הזמנות וביקורות נקלטות ברצף בעזרת StreamEngine ל־SQLite. צ׳אט Gradio מחבר יוצר (Generator) למעריך (Critic). שניהם מקבלים את אותה חבילת ראיות קבועה לכל שאלה.

- הדוח (הסבר, תרשים ותוצאות): [`submission/REPORT.pdf`](submission/REPORT.pdf).
- כל תוצרי הבדיקה נמצאים ב־[`submission/results/`](submission/results/). צילומי המסך נמצאים ב־[`submission/screenshots/`](submission/screenshots/).
- **קובץ ה־zip של ההגשה מכיל רק את הקבצים שכתבנו או השלמנו**, באותם נתיבים כמו בפרויקט. שאר הקבצים הם פרויקטי הקורס `etl-course-demo` ו־`streaming-course-demo`, בלי שינוי. הפרויקט המלא, מוכן להרצה, נמצא במאגר `github.com/noamyaish/AI_Engineering` בענף `assignment1`. אפשר גם להעתיק את קבצי ה־zip מעל פרויקטי הקורס, לאותם נתיבים.

## מבנה התיקיות ומקור כל רכיב

| תיקייה / קובץ | מקור | מה עשיתי |
|---|---|---|
| `etl-course-demo/` | פרויקט הקורס (ETL lab) | השלמתי את תרגיל הביקורות: `pipelines/04_reviews_pipeline.py`, `dbt_project/models/staging/stg_reviews.sql`, `dbt_project/models/marts/mart_product_reviews.sql`, `_reviews.yml` |
| `streaming-course-demo/` | פרויקט הקורס (Streaming lab) | ללא שינוי במנוע. השתמשתי ב־`StreamEngine`, `run_live`, `run_microbatch` |
| `part-c-chat/evidence.py` | **פיתוח עצמי** | שכבת השליפה: שאילתות קבועות ל־DuckDB ול־SQLite, צילום מצב עקבי ובדיקת התאמה בין המקורות |
| `part-c-chat/agent.py` | **פיתוח עצמי** | הנחיות היוצר והמעריך, סכמת `Evaluation` ב־Pydantic, לולאת תיקון של עד 3 ניסיונות, יומן בדיקה |
| `part-c-chat/app.py` | **פיתוח עצמי** | ממשק Gradio (RTL) עם לשוניות לשיחה, לחבילת הראיות וליומן הבדיקה |
| `part-c-chat/test_chat_mock_scenarios.py` | **פיתוח עצמי** | בדיקות חלק ד לצ׳אט עם מודל מדומה **[MOCK]** ונתונים אמיתיים |
| `submission/etl_report.py` | **פיתוח עצמי** | דוח טעינה וניקוי: טעינה חוזרת, ספירות לפי כלל, ערכי ייחוס |
| `submission/stream_experiments.py` | **פיתוח עצמי** | כל ניסויי הזרם של חלק ד על מסדים חדשים |

## 1. סביבת Python ותלויות

נדרשים Python 3.13 ו־[uv](https://docs.astral.sh/uv/). לכל פרויקט סביבה נפרדת, כפי שנלמד בקורס.

</div>

```bash
# ETL (dlt + dbt + DuckDB)
cd etl-course-demo
uv venv --python 3.13
uv pip install -r requirements-core.txt
cd ..

# Streaming (no external dependencies)
cd streaming-course-demo
uv sync --locked
cd ..

# Chat (gradio, openai, pydantic, duckdb)
cd part-c-chat
uv sync
cp .env.example .env    # fill in ONE key: OPENAI_API_KEY or GEMINI_API_KEY
cd ..
```

<div dir="rtl">

ב־Windows מחליפים את `.venv/bin/python` ב־`.venv\Scripts\python.exe`. קובץ `.env` לא נשמר ב־git. קובץ הדוגמה `part-c-chat/.env.example` מכיל רק את שמות המשתנים.

**הגנה על מפתחות:** אחרי `git clone` מריצים פעם אחת `git config core.hooksPath .githooks`. מאותו רגע, ה־hook `.githooks/pre-commit` חוסם כל קומיט שמכיל קובץ `.env`, או מחרוזת שנראית כמו מפתח API (`sk-…`, `AIza…`).

## 2. הכנת נתוני ה־ETL (חלק א)

</div>

```bash
cd etl-course-demo
.venv/bin/python pipelines/02_dlt_pipeline.py --offline   # customers, orders (merge), products
.venv/bin/python pipelines/04_reviews_pipeline.py         # reviews (replace) -> raw.reviews = 310
cd dbt_project && ../.venv/bin/dbt build --profiles-dir . && cd ..
.venv/bin/python exercises/check_exercise.py 1 2 3        # 14/14
cd ..
```

<div dir="rtl">

את כל התהליך, כולל טעינה חוזרת והוכחה שאין הכפלה, מריצים בפקודה אחת:

</div>

```bash
etl-course-demo/.venv/bin/python submission/etl_report.py
```

<div dir="rtl">

## 3. הפעלת שני מצבי הזרם (חלק ב)

מצב רשומה בודדת חי (`run_live`): יצרן מתמשך, `asyncio.Queue` מוגבל ושמירה ב־SQLite תחת `lab_runs/`:

</div>

```bash
cd streaming-course-demo
uv run python -m streaming_lab live --seconds 10 --queue-size 8
uv run python -m streaming_lab fixture --teaching    # 17 teaching deliveries + finalize_demo
cd ..
```

<div dir="rtl">

שני המצבים (`run_live` ו־`run_microbatch`) על אותו קלט, כולל כל ניסויי חלק ד:

</div>

```bash
streaming-course-demo/.venv/bin/python submission/stream_experiments.py
```

<div dir="rtl">

את המחברת `streaming-course-demo/Streaming_Lab_HE.ipynb` אפשר להריץ עם Run All. היא מציגה בזמן הריצה כמה אירועים יוצרו וכמה עובדו.

## 4. הפעלת הצ׳אט (חלק ג)

</div>

```bash
cd part-c-chat
uv run python app.py      # http://localhost:7860
```

<div dir="rtl">

בתפריט העליון בוחרים את מסד הזרם (קובץ `stream.db` תחת `streaming-course-demo/lab_runs/`). כדי לראות קליטה פעילה בזמן שיחה, מריצים במקביל בטרמינל אחר את `streaming_lab live` ובוחרים את מסד ה־`live-…` שלו.

## 5. הרצת הבדיקות (חלק ד)

</div>

```bash
etl-course-demo/.venv/bin/python submission/etl_report.py               # 19/19
streaming-course-demo/.venv/bin/python submission/stream_experiments.py # 30/30
part-c-chat/.venv/bin/python part-c-chat/test_chat_mock_scenarios.py                  # 5/5  [MOCK models]
cd streaming-course-demo && uv run python -m unittest discover -s tests && cd ..
```

<div dir="rtl">

| תיקיית תוצאות | תוכן |
|---|---|
| `submission/results/etl/` | פלט `dbt build`, פלט הבודק, לוגים של שתי הטעינות, ספירות לפי כלל, `mart_product_reviews.csv` |
| `submission/results/stream/` | `canonical_results` של שני המצבים, גדלי קבוצות וסיבות שחרור, חלונות, `late_events`, `dead_letters`, התראות, דוח התאמה, השוואת Grace, כפילות ו־replay |
| `submission/results/chat/` | יומן Actor/Critic אמיתי, תוצאות הבדיקות המדומות, בדיקה ידנית של שתי תשובות |

</div>
