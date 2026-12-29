<div dir="rtl">

# חוזה מסד הנתונים

טיוטה לאישור הקבוצה. הסכמה נמצאת ב־`database/migrations`.

## הרצה

</div>

```bash
docker compose up -d --wait
python -m database.migrate           # apply what is missing
python -m database.migrate --reset   # deletes all local data
```

<div dir="rtl">

## כללים לכולם

1. סכומים הם מספרים שלמים באגורות (`_agorot`). זמנים נשמרים ב־UTC. `NULL` פירושו לא ידוע, לא אפס ולא הסכמה.
2. יתרה משתנה רק דרך ספר התנועות. שאר הרכיבים קוראים מ־`wallet_balances` ומבצעים פעולות דרך השירותים הפיננסיים.
3. ספר התנועות, האישורים ויומן הביקורת הם להוספה בלבד.
4. במקום `now()` משתמשים ב־`business_now()`, כדי שאפשר יהיה לקדם את שעון התרגיל.
5. מיגרציה שכבר נדחפה לא משנים. מוסיפים קובץ חדש עם המספר הבא.

## מי משתמש במה

| חבר צוות | טבלאות | שימוש |
|---|---|---|
| מיכל | קבצים `001` עד `003` | בעלות |
| נועם | `fraud_risk_assessments`, `fraud_reviews`, `offers`, `human_decisions`, `plan_change_orders`, `retention_cases`, `customer_interactions`, `follow_up_tasks`, `contact_consents` | בעלות; המבנה בקובץ `004` הוא טיוטה |
| עדי | `app_users`, `operations`, `approvals` | זהות מאומתת, מצב פעולה והמתנה לאישור |
| טל | `outbox_events` | קריאה ועדכון `published_at` בלבד |
| סתיו | כל הטבלאות | קריאה בלבד דרך Ontop |

## בדיקת הונאה: הצעה לחוזה בין מיכל לנועם

הבדיקה נקראת פעמיים לכל העברה: `INITIATION` אחרי אישור השולח, ו־`PRE_COMMIT` אחרי אישור המקבל.

| כיוון | שדות |
|---|---|
| מיכל שולחת | `operation_id`, `operation_type`, `operation_version`, `assessment_phase`, `correlation_id` |
| נועם מחזיר | `assessment_id`, `decision` (`ALLOW` / `REVIEW` / `BLOCK`), `reason_codes` |

- הקריאה נעשית בלי נעילת מסד פתוחה. אחריה השירות הפיננסי בודק שוב יתרה, תוקף ומגבלות.
- אין תשובה או שהמודל לא זמין: `REVIEW`. בלי ציון מודל אין החלטה אוטומטית.
- משיכה: תמיד `REVIEW`, ציון ריק וסיבה `UNSUPPORTED_OPERATION`.
- אישור הבודק אינו מחליף את אישורי הלקוחות.

## אירועי Outbox

| `event_category` | משמעות |
|---|---|
| `CASH_MOVEMENT` | כסף זז; תמיד עם `ledger_transaction_id` |
| `NONCASH_OBLIGATION` | עמלה שנצברה וטרם נגבתה |
| `STATE_CHANGE` | שינוי מצב ללא תנועת כסף, למשל דחייה או פקיעה |

- `event_id` מזהה את האירוע ונשאר זהה בפרסום חוזר. לפיו מסירים כפילויות.
- `entity_version` קובע איזה עדכון חדש יותר.
- מפרסמים את השורות שבהן `published_at IS NULL`. מספר ב־`event_sequence` עלול לחסור, ולכן לא מסתמכים על רצף.
- סכומים ב־`amounts_agorot` בנפרד: `principal`, `fee`, `interest`.

</div>
