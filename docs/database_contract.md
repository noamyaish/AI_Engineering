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
- הממשק בקוד: `RiskService.assess(request)` ב־`financial_core/risk.py`. נועם שומר שורה ב־`fraud_risk_assessments` עם `evaluated_at = business_now()` ומחזיר `assessment_id`.
- אחרי החלטת בודק ב־`fraud_reviews` קוראים ל־`transfers.continue_after_review` או ל־`withdrawals.continue_after_review`.
- עד שהמודל מוכן משתמשים ב־`StubRiskService`. ההחלטות שלו מסומנות `POLICY_STUB` ואינן תוצאת מודל.

## שינוי תוכנית שירות: הצעה לחוזה בין מיכל לנועם

1. נועם שומר ב־`offers` שורה מסוג `SERVICE_PLAN` עם `current_assignment_id`, `expected_assignment_version`, `proposed_plan_id` ו־`effective_at` שהוא תחילת החודש הבא ב־UTC, ואת שני האישורים ב־`human_decisions`.
2. אחרי `CUSTOMER_ACCEPTED` קוראים ל־`service_plans.schedule_plan_change`. ההצעה עוברת ל־`CHANGE_SCHEDULED`.
3. בדחייה לא קוראים לשירות, והתוכנית נשארת כפי שהיא.

## הצעת פיקדון: הצעה לחוזה בין מיכל לנועם

1. נועם קורא ל־`deposits.check_deposit`, ומקבל את התנאים המדויקים או סירוב. `INFORMATION_REQUIRED` פירושו שצריך לשאול את הלקוח.
2. נועם שומר ב־`offers` שורה מסוג `DEPOSIT` עם התנאים האלה, ואת שני האישורים ב־`human_decisions`: קודם נציג מהסניף של הלקוח, ואז הלקוח.
3. אחרי שההצעה במצב `CUSTOMER_ACCEPTED`, הלקוח קורא ל־`deposits.open_deposit`. הכול נבדק שוב לפני שהכסף זז.

## שירותים פיננסיים: מה עדי חושפת ככלים

החיבור נפתח עם `connect(autocommit=True)`. ה־`user_id` מגיע מההזדהות בשרת, ולעולם לא מטיעוני הכלי.

| פעולה | פונקציה |
|---|---|
| יתרה והיסטוריה | `balances.get_balance`, `balances.get_transactions` |
| הצגת תנאים לשולח | `transfers.quote_transfer` |
| אישור שולח ויצירת העברה | `transfers.create_transfer` |
| העברות שמחכות למקבל | `transfers.get_pending_incoming_transfers` |
| אישור או דחייה של המקבל | `transfers.approve_incoming_transfer`, `transfers.reject_incoming_transfer` |
| ביטול ומצב העברה | `transfers.cancel_transfer`, `transfers.get_transfer` |
| בקשת תשלום | `requests.request_payment`, `requests.approve_payment_request`, `requests.reject_payment_request` |
| משיכה: הכנה, אישור, ביטול ומצב | `withdrawals.prepare_withdrawal`, `confirm_withdrawal`, `cancel_withdrawal`, `get_withdrawal_status` |
| מקורות מימון | `funding.get_funding_sources` |
| טעינה מכרטיס | `funding.prepare_card_funding`, `confirm_card_funding`, `cancel_card_funding`, `get_card_funding` |
| בירור חיוב לא ידוע | `funding.reconcile_card_funding` |
| פיקדונות: פתיחה, צפייה ופדיון | `deposits.open_deposit`, `get_deposits`, `redeem_deposit` |
| פדיון מתוזמן | `deposits.mature_deposits` |
| חשבונות עמלה: צפייה ותשלום | `fee_invoices.get_fee_invoices`, `pay_invoice` |
| יצירת חשבונות מתוזמנת, ובירור חיוב לא ידוע | `fee_invoices.create_due_invoices`, `reconcile_invoice` |
| שינוי תוכנית ושימוש בשירות | `service_plans.schedule_plan_change`, `record_service_use` |
| החלפת תוכנית ודמי חבילה, מתוזמן | `service_plans.apply_due_plan_changes`, `charge_monthly_fees` |
| קידום שעון (מנהל בלבד) | `clock.set_clock` |

- כל תשובה כוללת `operation_id`, `operation_type`, `status`, `row_version`, `next_action`, `expires_at`, `correlation_id`.
- פעולות שפג תוקפן נסגרות על ידי `transfers.expire_due_transfers`, `requests.expire_due_requests` ו־`withdrawals.expire_due_withdrawals`. מריצים אותן באופן מחזורי.
- סירוב מגיע כ־`FinancialError` עם `code` קבוע ו־`details`.
- אם העמלה השתנתה, האישור מחזיר `PENDING_RECIPIENT` עם `status_reason = FEE_CHANGED`. מציגים למקבל את ההצעה החדשה ומבקשים אישור נוסף.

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
