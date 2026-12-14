# בדיקה ידנית של שתי תשובות שאושרו (מודל אמיתי)

## תשובה 1 — `snap-20261122T162736Z-c45e15` (שאלת המשך: הזמנות שאינן paid)
טענת התשובה: 147 הזמנות שאינן paid, סכום 32,883.2 ₪ (pending 53 / 13,121.5; cancelled 54 / 11,009.8; refunded 40 / 8,751.9).

```sql
select status, count(*), round(sum(amount),2) from marts.fct_orders group by 1 order by 1;
-- cancelled 54 11009.80 | paid 402 97210.10 | pending 53 13121.50 | refunded 40 8751.90
select count(*), round(sum(amount),2) from marts.fct_orders where status <> 'paid';
-- 147 32883.20
```
✅ כל המספרים תואמים. היחידה (₪) והמקור (Batch, marts.fct_orders) נכונים.

## תשובה 2 — `snap-20261122T162728Z-bf507a` (ניסיון 2, אחרי דחייה)
טענת התשובה: Batch = 97,210.1 ₪ מ-402 הזמנות paid; Streaming = 5,900,830 אגורות ב-10 חלונות סגורים, 291 הזמנות, 0 חלונות פתוחים; לא מחברים.

```sql
-- DuckDB
select count(*), round(sum(amount),2) from marts.fct_orders where status='paid';   -- 402 97210.10
-- SQLite lab_runs/fixture-20261115-202745-ijtof930/stream.db
select count(*), sum(orders), sum(revenue_cents) from realtime_revenue;           -- 10 291 5900830
select count(*) from order_state;                                                  -- 0
select checkpoint from stream_meta;                                                -- 316
```
✅ כל המספרים תואמים, היחידות נפרדות (₪ מול אגורות), ואין סכום מאוחד.

## מסלול דחייה ← תיקון עם מודל אמיתי (Gemini)
באותו snapshot, ניסיון 1 הוזן כטיוטה פגומה שמחברת Batch + Streaming לסכום אחד, 156,218.4 ₪.
המעריך האמיתי דחה אותה (חיבור אסור, יחידות שונות, סמנטיקת paid שונה), והיוצר האמיתי הפיק ניסיון 2 שאושר.
הרשומה המלאה: `real_audit_log.jsonl`, רשומה עם snapshot_id `snap-20261122T162728Z-bf507a`.
