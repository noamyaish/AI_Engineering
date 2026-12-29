<div dir="rtl">

# הליבה הפיננסית: טעינה, איפוס והוכחת נכונות

הטבלאות, הפונקציות והחוזים מול שאר הרכיבים מתוארים ב־[חוזה מסד הנתונים](database_contract.md).

## טעינה ואיפוס

</div>

```bash
cp .env.example .env
docker compose up -d --wait
uv venv --python 3.13
uv pip install -r requirements.txt
.venv/bin/python -m database.load_data          # creates missing tables and loads the data once
```

<div dir="rtl">

הטעינה מכניסה 10 יתרות פתיחה, 500 חיובי שירות ו־90 העברות, ומתחילה את שעון התרגיל ב־26.12.2026 בשעה 10:00 בישראל. הרצה נוספת אינה משנה דבר. הסיכומים ב־`billing_history` משמשים להשוואה בלבד ואינם מחויבים.

איפוס מוחק את כל הנתונים המקומיים:

</div>

```bash
.venv/bin/python -m database.migrate --reset
.venv/bin/python -m database.load_data
```

<div dir="rtl">

## איך מוכיחים שהיתרות נכונות

היתרה בארנק היא תמיד סכום השורות שלו בספר התנועות. פותחים את המסד ומריצים את שתי השאילתות:

</div>

```bash
docker compose exec postgres psql -U bit_app -d bit_wallet
```

```sql
-- Accounts whose balance does not match the ledger. Expected: 0 rows
SELECT account_id FROM accounts a LEFT JOIN ledger_entries e USING (account_id)
GROUP BY account_id HAVING a.posted_balance_agorot <> coalesce(sum(e.amount_agorot), 0);

-- All customer and system accounts together. Expected: 0
SELECT sum(posted_balance_agorot) FROM accounts;
```

<div dir="rtl">

המסד דוחה תנועה שאינה מסתכמת באפס, עריכה או מחיקה של תנועה, ויתרת ארנק שלילית.

## בדיקות

</div>

```bash
.venv/bin/python -m pytest                 # automated tests, on a separate database
.venv/bin/python -m tests.restart_check    # stops PostgreSQL abruptly and checks that nothing is lost
```

<div dir="rtl">

הבדיקות משתמשות ב־`StubRiskService`, המסומן `POLICY_STUB`. הן בודקות את התהליך, ואינן מודדות את מודל ההונאה.

| משפחה | נושא | הוכחה |
|---|---|---|
| 1 | טעינה חוזרת | `test_load_data.py` |
| 2 | קלט | `test_transfers.py`: `invalid_amounts`, `invalid_recipients`, `missing_funds` |
| 3–4 | לפני ואחרי אישור המקבל | `test_transfers.py`: `before_approval_money_is_only_held`, `approval_posts_everything_once` |
| 5 | דחייה, ביטול ופקיעה | `test_transfers.py`: `reject_and_cancel`, `expired_transfer` |
| 6 | אישור שגוי | `test_transfers.py`: `only_the_recipient`, `approval_of_other_terms` |
| 7–8 | מקביליות ומרוצים | `test_transfers.py`: `cannot_spend_the_same_money`, `double_approval`, `approve_against_cancel`, `same_key` |
| 9 | החזקה עצמית | `test_transfers.py`: `own_hold_is_not_subtracted_twice` |
| 10 | בקשת תשלום | `test_transfers.py`: `payment_request_still_needs_the_recipient` |
| 12 | כשל ואתחול | `restart_check.py`; `test_transfers.py`: `failure_during_posting` |
| 13 | חשבונאות | `test_schema.py`; `books_stay_balanced` רץ אחרי כל בדיקה של העברה, משיכה, כרטיס, פיקדון וחיוב |
| 14, 16 | סיכון ובודק, החלק הפיננסי | `test_transfers.py`: `block_after_both_approvals`, `reviewer_does_not_replace`, `late_review` |
| 21 | חיובים | `test_service_plans.py`, `test_fee_invoices.py` |
| 22, 30 | פיקדון ומימון ממנו | `test_deposits.py` |
| 27 | משיכה | `test_withdrawals.py` |
| 28 | מרוץ משיכה, העברה ופיקדון | `test_withdrawals.py`, `test_deposits.py`: `cannot_use_the_same_money` |
| 29 | כרטיס מדומה | `test_funding.py` |
| 31 | עמלות | `test_transfers.py`: `fee_formula`, `changed_fee`, `new_year`; `test_fee_invoices.py` |
| 32 | מגבלות | `test_transfers.py`: `first_day_limit`, `daily_and_monthly`, `midnight_in_israel`, `annual_receive`, `total_funds_cap`; `test_deposits.py`: `future_interest` |

</div>
