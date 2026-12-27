# מטלה 3 — ליגת השירות בבנק

<div dir="rtl">

מערכת המדמה שירות ללקוחות בבנק: אירועי שירות עוברים מ־Kafka דרך Flink לטבלאות Iceberg, נקראים ב־Doris דרך קטלוג Polaris, ומחושבים כמדדים, ניקוד וליגה ב־Cube. Superset והצ׳אט (MCP + Gradio) צורכים רק את Cube.

**מצב נוכחי: שלב 1 — התקנה וחוזה.** המסמך יורחב בכל שלב.

## תרשים

</div>

```mermaid
flowchart LR
    UI["Gradio + Producer<br/>(Python, host)"] -->|"key = team_id:service_id"| K[["Kafka<br/>bank.service.events<br/>bank.service.evaluations<br/>bank.service.rejected"]]
    K --> F["Flink 1.20<br/>validate · dedup · late events<br/>checkpoints"]
    F -->|"Iceberg commit (flink_writer)"| P["Polaris 1.9<br/>catalog: league<br/>namespace: bank_service"]
    F -->|"Parquet + metadata"| M[("MinIO<br/>league-warehouse")]
    P --- PG[("PostgreSQL<br/>Polaris metadata only")]
    D["Doris 4.1<br/>catalog: lake (doris_reader)"] -->|"load table"| P
    D -->|"read files"| M
    C["Cube 1.8<br/>views · measures · access policies"] -->|"MySQL protocol<br/>user cube_reader (SELECT only)"| D
    S["Superset 6.1"] -->|"Cube SQL API<br/>league_viewer only"| C
    MCP["MCP server"] -->|"REST + JWT<br/>issued by the server"| C
    UI --> MCP
```

<div dir="rtl">

## גרסאות מוצמדות

כל התמונות מוצמדות ל־digest, כמו במאגר הקורס `paulavrahami/kafka-python-lesson` ב־commit `fe0271c`.

| רכיב | גרסה | הערה |
|---|---|---|
| Kafka | `apache/kafka:3.9.1` | KRaft, broker יחיד |
| Flink | `flink:1.20.3-scala_2.12-java17` | עם Kafka connector 3.4.0-1.20, ‏Iceberg 1.9.2 ו־Hadoop client 3.4.1 (`docker/Flink.Dockerfile`) |
| MinIO | `RELEASE.2025-10-15T17-29-55Z` | נבנה מקוד מקור (`docker/Minio.Dockerfile`) |
| Polaris | `apache/polaris:1.9.1` | ו־`polaris-admin-tool:1.9.1` ל־bootstrap |
| PostgreSQL | `postgres:17.7` | מטא־דטה של Polaris בלבד; אינו מחסן הנתונים העסקי |
| Doris | `apache/doris:all-in-one-4.1.5` | FE ו־BE במכולה אחת |
| Cube | `cubejs/cube:v1.8.39` | REST ו־SQL API (פרוטוקול Postgres) |
| Superset | `apache/superset:6.1.0` | עם `psycopg2-binary==2.9.10` |
| Python | 3.13 (`uv`) | תלויות ב־`pyproject.toml` וב־`uv.lock` |

## מפת פורטים

כל הפורטים מפורסמים על `127.0.0.1` בלבד. אפשר לשנות כל אחד מהם ב־`.env`.

| שירות | פורט במחשב | פורט פנימי | משתנה |
|---|---|---|---|
| MinIO API / Console | 29000 / 29001 | 9000 / 9001 | `A3_MINIO_PORT`, `A3_MINIO_CONSOLE_PORT` |
| Polaris API / Health | 28181 / 28182 | 8181 / 8182 | `A3_POLARIS_PORT`, `A3_POLARIS_HEALTH_PORT` |
| Kafka (מהמחשב) | 29092 | 29092 (בתוך הרשת: `kafka:9092`) | `A3_KAFKA_PORT` |
| Flink UI / REST | 28081 | 8081 | `A3_FLINK_PORT` |
| Flink SQL Gateway | 28083 | 8083 | `A3_FLINK_GATEWAY_PORT` |
| Doris HTTP / MySQL | 28030 / 29030 | 8030 / 9030 | `A3_DORIS_HTTP_PORT`, `A3_DORIS_MYSQL_PORT` |
| Cube REST | 24000 | 4000 | `A3_CUBE_PORT` |
| Cube SQL API | 25432 | 15432 | `A3_CUBE_SQL_PORT` |
| Superset | 28088 | 8088 | `A3_SUPERSET_PORT` |

PostgreSQL של Polaris אינו מפורסם למחשב. בתוך רשת Compose ה־host של Cube עבור Superset הוא `cube`, ולא `localhost`.

## זהויות ושכבות הרשאה (שלב 1)

| שכבה | זהות | הרשאה |
|---|---|---|
| Polaris | `flink_writer` | ‏`CATALOG_MANAGE_CONTENT` על הקטלוג `league` — כתיבת טבלאות |
| Polaris | `doris_reader` | קריאה בלבד: רשימת namespaces וטבלאות, מאפיינים וקריאת נתונים. `health` מוודא שהוא מקבל 403 ביצירת namespace |
| Doris | `cube_reader` | ‏`SELECT_PRIV` על `lake.bank_service.*` בלבד |
| Cube REST | JWT ‏HS256 שהשרת מנפיק | תפקיד אחד מתוך: `representative`, `branch_manager`, `evaluator`, `league_viewer`, `competition_admin`. ‏`cube/cube.js` דוחה טוקן בלי תפקיד, קבוצה או סניף מתאימים |
| Cube SQL API | `league_viewer` | ‏`checkSqlAuth` ממפה את החשבון של Superset להקשר `league_viewer` בלבד |

מדיניות הסינון לפי קבוצה, סניף ונציג תוגדר במודל של Cube בשלבים 3 ו־5.

**מגבלה מתועדת:** ל־MinIO אין STS במערך המעבדה, ולכן Flink ו־Doris ניגשים לקבצים עם משתמש MinIO אחד. ההפרדה בין כתיבה לקריאה נאכפת ב־Polaris (טעינת טבלאות ו־commit), ולא ברמת הקבצים.

## משאבי מחשב

| רכיב | מגבלה |
|---|---|
| Doris | ‏4GB, ‏2 CPU |
| Flink (JobManager + TaskManager + SQL Gateway) | ‏1GB + 1.5GB + ‏~1GB |
| Cube, Superset | ‏1GB כל אחד |
| Polaris, Kafka, MinIO, PostgreSQL | ‏~0.5GB כל אחד |

אלה המגבלות העליונות. בפועל הצריכה נמוכה יותר (ראו מדידה למטה); מומלץ להקצות ל־Docker Desktop לפחות 8GB זיכרון.

**נמדד בפועל** (27 בדצמבר 2026, ‏Docker Desktop 29.9 על Apple Silicon, ‏10 מעבדים ו־8GB לדוקר, מערך במנוחה אחרי ה־bootstrap): ‏Doris ‏2.6GB, ‏TaskManager ‏0.6GB, ‏JobManager ‏0.6GB, ‏SQL Gateway ‏0.4GB, ‏Polaris ‏0.3GB, ‏Kafka ‏0.3GB, ‏Superset ‏0.2GB, ‏PostgreSQL ‏0.1GB, ‏Cube ‏0.1GB, ‏MinIO ‏0.1GB. **סה״כ כ־5.3GB.** ‏8GB לדוקר הספיקו לשלב 1. הצריכה תימדד שוב כש־Flink יריץ job.

זמן הקמה שנמדד: כ־4 דקות להעלאת השירותים, אחרי שהתמונות כבר ירדו ונבנו. ה־bootstrap לוקח פחות מ־5 שניות.

## הרצה ממחשב נקי — שלב 1

כל הפקודות רצות מהתיקייה `assignment3/`.

</div>

```bash
uv sync
```

```bash
uv run python -m league.init_env
```

```bash
docker compose up -d --build --wait sqlgateway doris
```

```bash
uv run python -m league.bootstrap
```

```bash
docker compose up -d --wait
```

```bash
uv run python -m league.health
```

```bash
uv run pytest
```

<div dir="rtl">

1. `uv sync` — מתקין Python 3.13 ואת התלויות.
2. `league.init_env` — יוצר `.env` מתוך `.env.example` עם סיסמאות אקראיות מקומיות. אם `.env` כבר קיים, הוא לא משתנה.
3. `docker compose up ... sqlgateway doris` — בונה את Flink ו־MinIO ומפעיל את שכבת הנתונים: ‏Kafka ויצירת הנושאים, ‏Flink, ‏MinIO, ‏Polaris ו־Doris. ההרצה הראשונה ארוכה בגלל בניית MinIO מקוד מקור והורדת התמונות.
4. `league.bootstrap` — יוצר את ה־bucket, את הקטלוג וה־namespace ב־Polaris, את שני חשבונות השירות (הסודות נכתבים ל־`.env` בלבד), את הקטלוג `lake` ב־Doris ואת המשתמש `cube_reader`. הרצה חוזרת אינה משנה דבר שכבר תקין.
5. `docker compose up -d --wait` — מפעיל את Cube ואת Superset. ‏Cube נחשב תקין רק אחרי שהוא מתחבר ל־Doris עם `cube_reader`, ולכן הוא עולה רק אחרי ה־bootstrap.
6. `league.health` — בודק חיבור אמיתי לכל רכיב, כולל שתי בדיקות שליליות: סיסמה שגויה ל־Cube SQL וטוקן מזויף ל־Cube. התוצאה נשמרת ב־`evidence/stage1_health.json`, בלי סודות.
7. `pytest` — בדיקות החוזים. רצות בלי Docker ובלי מפתח OpenAI.

### עצירה וניקוי

עצירה של הפרויקט הזה בלבד. הנתונים נשמרים ב־volumes:

</div>

```bash
docker compose down
```

<div dir="rtl">

מחיקת כל הנתונים של הפרויקט (volumes) היא פעולה נפרדת ומפורשת, ואי אפשר לבטל אותה:

</div>

```bash
docker compose down --volumes
```

<div dir="rtl">

## חוזי נתונים

| קובץ | תוכן |
|---|---|
| `assignment_03_bank_service_cases.json` | חבילת 20 המקרים הרשמית, ללא שינוי |
| `contracts/service_event.schema.json` | אירוע שירות (סעיף 5). מבנה בלבד; שיוכים, גרסאות, כפילויות ואיחורים נבדקים ב־Flink |
| `contracts/service_evaluation.schema.json` | הגשה, אישור וביטול של גרסת הערכה. אין בו שדה ציון: הציון מחושב רק ב־Cube |
| `contracts/team_service_results.schema.json` | שורה בקובץ `team_service_results.jsonl`, חוזה משותף בגרסה 1 (סעיף 8) |
| `contracts/examples/` | דוגמאות תקינות, שהבדיקות מאמתות |

**נושאי Kafka:** ל־`bank.service.events` ול־`bank.service.evaluations` יש 3 מחיצות, והמפתח הוא `team_id:service_id`, כך שכל האירועים של שירות אחד נשמרים בסדר באותה מחיצה. ‏`bank.service.rejected` מקבל רשומות פסולות עם סיבה. יצירה אוטומטית של נושאים כבויה.

## מקורות וקוד ממוחזר

| קובץ | מקור | שינויים |
|---|---|---|
| `docker/Flink.Dockerfile`, `docker/Minio.Dockerfile` | `kafka-python-lesson` ‏`fe0271c` | ללא שינוי |
| `docker-compose.yml` | ‏`polaris_stack`, ‏`cube_bank_lab` ו־`superset_stack` באותו מאגר | פרויקט Compose אחד, סודות מ־`.env`, פורטים חדשים, healthchecks ל־Flink, יצירת נושאים |
| `docker/superset/` | ‏`superset_stack` | יצירת מנהל מ־`.env`, host של Cube לפי שם השירות |
| `league/bootstrap.py` (יצירת bucket) | ‏`polaris_stack/lab.py` | שני חשבונות שירות במקום root, כתיבת הסודות ל־`.env` |
| `cube/cube.js` | ‏`cube_bank_lab/conf/cube.js` | חמישה תפקידים, ‏`checkSqlAuth` לחשבון הליגה |

מחברות 08 ו־09 שמוזכרות במטלה הן `07_cube_bank_data_products_HE.ipynb` ו־`08_cube_branch_permissions_HE.ipynb` במאגר הקורס, אחרי שינוי המספור ב־17 בדצמבר 2026.

</div>
