<div dir="rtl">

# חוזה שרת MCP

הכלי `get_balance` דורש כברירת מחדל זהות מאומתת וקורא את ארנק הלקוח מ־PostgreSQL. בהרצה עם `--demo` מתקבלת יתרה סינתטית קבועה ללא גישה למסד. הקטלוג ציבורי ומדומה בשני המצבים. אין אפשרות להעביר כסף.

הקוד נמצא ב־[server.py](../mcp_server/server.py), הסכימות ב־[contracts.py](../mcp_server/contracts.py) והבדיקות ב־[test_server.py](../tests/mcp_server/test_server.py).

## הרצה ובדיקה

מריצים משורש המאגר עם `uv` ו־Python 3.13 או 3.14. ההדגמה נבדקה עם Python 3.14.6, חבילת MCP בגרסה 1.30.0 ו־Pydantic בגרסה 2.14.4. אין צורך ב־PostgreSQL או במפתח למודל שפה.

</div>

~~~powershell
uv sync --project mcp_server --locked
uv run --project mcp_server --locked python -m pytest --confcutdir=tests/mcp_server tests/mcp_server -q
~~~

<div dir="rtl">

התוצאה הצפויה היא `27 passed, 4 skipped`. הדגל `--confcutdir` מבודד את הבדיקות מהאתחול האוטומטי של מסדי הבדיקה ב־[conftest.py](../tests/conftest.py). [בדיקות ההזדהות](../tests/mcp_server/test_auth.py) משתמשות בחיבור מדומה. [בדיקת הכניסה והיתרה](../tests/mcp_server/test_demo_login.py) מעבירה אסימון שהונפק לשרת ובודקת קריאת MCP בזיכרון.

### בדיקת התחברות מול PostgreSQL

ארבע [בדיקות האינטגרציה](../tests/mcp_server/test_postgres.py) דורשות מנוע Docker מקומי פעיל ופקודת `docker` זמינה בטרמינל. בהרצה הראשונה Docker עשוי להוריד את `postgres:17.7`. מריצים ב־PowerShell משורש הפרויקט:

</div>

~~~powershell
$env:BIT_TEST_POSTGRES = "1"
try {
    uv run --project mcp_server --locked python -m pytest --confcutdir=tests/mcp_server tests/mcp_server -q
} finally {
    Remove-Item Env:BIT_TEST_POSTGRES
}
~~~

<div dir="rtl">

התוצאה הצפויה היא `31 passed`. הבדיקה מפעילה מכולה זמנית בפורט מקומי פנוי וטוענת את נתוני הקורס. היא מריצה את הלקוח והשרת בעותק זמני עם הגדרות נפרדות. אין צורך לשנות את `.env` של הפרויקט או לאפס את מסד הפיתוח. בסיום הבדיקה מוחקת את קובץ ההגדרות הזמני ועוצרת את המכולה שמוגדרת להסרה אוטומטית.

| משתמש | התוצאה הנבדקת |
|---|---|
| `U-C001` ו־`U-C002` | לכל לקוח מוצגת היתרה הזמינה שלו לפי שאילתה עצמאית מול `wallet_balances` |
| `U-ADMIN-1` | הכניסה מותרת, אך קריאת הארנק נדחית בגלל התפקיד |
| `U-C003` | המשתמש קיים בנתוני התרגיל, אך אינו ברשימת ההדגמה ולכן הכניסה נדחית |

הבדיקה `test_mcp_session` מפעילה תהליך שרת אחד ומחזיקה אותו פתוח לאורך השיחה. הלקוח מבצע `initialize`, מגלה את הכלים, קורא יתרה, מגלה משאבים וקורא את הקטלוג. לבסוף הוא מוודא שקריאה ל־`confirm_transfer`, שאינו רשום, נכשלת.

להפעלת שרת הדגמה בלבד משתמשים בפקודה הבאה כפקודת ההפעלה של לקוח תומך `stdio`.

</div>

~~~powershell
uv run --project mcp_server --locked python -m mcp_server.server --demo
~~~

<div dir="rtl">

השרת ממתין להודעות MCP בקלט התקני. אין מסך כניסה או כתובת דפדפן. הפלט התקני מיועד לפרוטוקול בלבד. בהרצה ידנית עוצרים באמצעות `Ctrl+C`.

## הזדהות בקריאת יתרה

להפעלת שרת עם חיבור למסד מסירים את `--demo`. נדרש תהליך מקומי נפרד לכל משתמש. תהליך היישום המהימן יעביר אסימון קצר מועד במשתנה הסביבה `BIT_SESSION_TOKEN` של תהליך השרת. השרת קורא את `BIT_SESSION_KEY` מקובץ `.env` בשורש המאגר בלבד. יש להשתמש במפתח אקראי חזק של 32 בתים לפחות ולשמור אותו מחוץ ל־Git. אין להעביר מפתח או אסימון לצ׳אט, לטיעוני הכלים או לשורת הפקודה.

[אימות האסימון](../auth/session.py) דורש JWT חתום ב־`HS256` עם `iss=bit-app`, ‏`aud=bit-mcp`, ‏`sub` שהוא מזהה משתמש, זמן הנפקה `iat` ותוקף `exp`. האסימון אינו קובע תפקיד או בעלות. בכל קריאה [קורא הארנק](../mcp_server/wallet.py) מפעיל את `require_customer` ובודק שהארנק שייך ללקוח הפעיל. החיבור המקומי מניח שסביבת ההרצה וקובץ הסודות בשליטת היישום המהימן.

### בחירת משתמש הדגמה מול PostgreSQL

[לקוח ההדגמה](../auth/demo_login.py) מיועד למחשב מקומי עם נתוני התרגיל בלבד. כל מי שמריץ אותו יכול לבחור כל זהות שהותרה בהגדרות. אין כאן אימות סיסמה או הוכחת זהות של אדם. אין לחשוף את בחירת המשתמש ככלי MCP או כשירות ציבורי.

1. מכינים את מסד התרגיל לפי [חוזה המסד](database_contract.md) ומוודאים שהמשתמשים והארנקים נטענו. מגדירים את פרטי החיבור ב־`.env` בשורש כדי ששני התהליכים יפנו לאותו מסד.
2. מוסיפים לקובץ המקומי `BIT_DEMO_USERS=U-C001,U-C002` ואת `BIT_SESSION_KEY` האקראי. בלי רשימה מפורשת הכניסה סגורה. אין להעלות את הקובץ למאגר.
3. מריצים משורש המאגר ללא `--demo`. הדגל מפעיל ארנק קבוע ועוקף את מסלול הכניסה לצורך הדגמה בלבד.

</div>

~~~powershell
uv run --project mcp_server --locked python -m auth.demo_login U-C001
~~~

<div dir="rtl">

הלקוח בודק שהמשתמש פעיל ואינו חשבון מערכת, מנפיק אסימון לחמש דקות, מפעיל שרת מקומי דרך `stdio` וקורא ל־`get_balance` עם קלט ריק. בסיום הוא מציג את היתרה הזמינה בשקלים או הודעת שגיאה וסוגר את התהליך. האסימון אינו מודפס. התוקף מבוסס על זמן המערכת כדי שקידום שעון התרגיל לא ישנה את משך ההתחברות.

| מצב | קוד | צעד הבא |
|---|---|---|
| אסימון חסר, שגוי או פג תוקף, או מפתח חסר | `UNAUTHENTICATED` | `SIGN_IN` |
| משתמש לא פעיל, תפקיד שגוי או ארנק לא מורשה | `NOT_AUTHORIZED` | `STOP` |
| שירות היתרות אינו זמין | `SERVICE_UNAVAILABLE` | `RETRY` |

בכל המקרים האלה `data=null`. במצב המאומת המקור הוא `WALLET` גם בכשל. אין מעבר אוטומטי לנתוני דמה. העברת טיעונים לכלי נדחית כשגיאת MCP.

## דוגמת get_balance במצב הדגמה

הקלט הוא אובייקט ריק `{}`. הכלי אינו מגדיר פרמטר לבחירת לקוח. דוגמה ל־`structuredContent` עם מזהים להמחשה בלבד:

</div>

~~~json
{
  "operation_id": "a31ac49b-3365-47a6-8d4f-e61797ccb665",
  "operation_type": "GET_BALANCE",
  "correlation_id": "26f55aa8-3ced-4439-b124-164c3f62e5d9",
  "row_version": null,
  "expires_at": null,
  "source": "MOCK",
  "status": "SUCCESS",
  "next_action": "NONE",
  "data": {
    "currency": "ILS",
    "posted_agorot": 100000,
    "reserved_agorot": 15000,
    "available_agorot": 85000
  },
  "error": null
}
~~~

<div dir="rtl">

מתוך 1,000 ₪ רשומים, 150 ₪ שמורים ולכן 850 ₪ זמינים. הסכומים חייבים להיות מספרים שלמים באגורות, ללא ערכים שליליים. החוזה בודק שסכום היתרה הזמינה והכסף השמור שווה ליתרה הרשומה.

בכל קריאת דמה נוצרים שני מזהים חדשים. אין רשומת פעולה פיננסית מתמשכת ולכן אין גרסה או תוקף. בכשל חיבור או חריגה מזמן ההמתנה מתקבלים `status=ERROR`, ‏`next_action=RETRY`, ‏`data=null` והשדה הבא:

</div>

~~~json
{
  "error": {
    "code": "SERVICE_UNAVAILABLE",
    "message_he": "לא ניתן לקבל את היתרה כרגע. אפשר לנסות שוב.",
    "retryable": true
  }
}
~~~

<div dir="rtl">

הלקוח בודק קודם את `isError` של MCP ואחר כך את `status` בתוצאה המובנית. כך אפשר להבחין בין כלי לא מוכר לבין כלי שהופעל והחזיר שגיאת שירות.

## המשאב הזמין — קטלוג מוצרים

קוראים את `bit://catalog/products` באמצעות `read_resource`. התוכן הוא טקסט מסוג `application/json` לקריאה בלבד.

</div>

~~~json
{
  "source": "MOCK",
  "products": [
    {"product_id": "DEMO-01", "name_he": "העברה דיגיטלית"},
    {"product_id": "DEMO-02", "name_he": "פיקדון לדוגמה"}
  ]
}
~~~

<div dir="rtl">

## הצעה לחיבור השירותים הפיננסיים

הטבלה מתארת כלים מתוכננים מול [חוזה מסד הנתונים](database_contract.md). הפונקציות ב־[transfers.py](../payments/transfers.py) וב־[requests.py](../payments/requests.py) קיימות בשירות הפיננסי. הן עדיין אינן רשומות בשרת MCP.

השרת יפתח חיבור באמצעות `connect(autocommit=True)` ויספק בעצמו את `user_id` המאומת ואת שירות הסיכון כשנדרש. הטבלה מציגה את השדות העסקיים. אישור אנושי מחייב גם אימות נפרד של התנאים שהוצגו, כמתואר ב[ארכיטקטורת הסוכנים](agent_architecture.md).

| כלי מוצע | שדות עסקיים | שירות ותוצאה |
|---|---|---|
| `prepare_transfer` | `receiver_customer_id`, `amount_agorot` | `transfers.quote_transfer` מחזיר סכום, עמלה, יתרה צפויה, פער מימון ומגבלות ללא יצירת העברה |
| `confirm_transfer` | פרטי ההצעה המאושרת ו־`idempotency_key` | `transfers.create_transfer` מחזיר העברה ומצבה לאחר החלטת השולח |
| `get_pending_incoming_transfers` | אין | `transfers.get_pending_incoming_transfers` מחזיר רשימה למקבל המחובר |
| `get_transfer` | `transfer_request_id` | `transfers.get_transfer` מחזיר את השדות המותרים לצד המחובר |
| `approve_incoming_transfer` | `transfer_request_id`, `amount_agorot`, `fee_quote_version`, `fee_agorot` | `transfers.approve_incoming_transfer` מחזיר מצב עדכני אחרי בדיקות השירות |
| `reject_incoming_transfer`, `cancel_transfer` | `transfer_request_id` וסיבה אופציונלית | פונקציות באותם שמות ב־`transfers`, למקבל ולשולח בהתאמה |
| `request_payment` | `payer_customer_id`, `amount_agorot`, `idempotency_key`, הערה אופציונלית | `requests.request_payment` יוצר בקשה ללא החזקה |
| `approve_payment_request` | `payment_request_id`, `amount_agorot` | `requests.approve_payment_request` מתחיל העברה מצד המשלם |
| `get_payment_request`, `reject_payment_request`, `cancel_payment_request` | `payment_request_id` | פונקציות באותם שמות ב־`requests` מחזירות את מצב הבקשה |

### מיפוי יתרה ופעולות

בקריאת יתרה מזוהה קוראים רק את הארנק המורשה מתוך [wallet_balances](../database/migrations/002_ledger.sql). ממפים `posted_balance_agorot` אל `posted_agorot`, ‏`held_agorot` אל `reserved_agorot` ו־`available_balance_agorot` אל `available_agorot`.

בתוצאת פעולה קיימת מעבירים את `operation_id`, ‏`operation_type`, ‏`status`, ‏`row_version`, ‏`next_action`, ‏`expires_at` ו־`correlation_id` מהשירות. שומרים בנפרד את מזהה ההעברה או בקשת התשלום. להצעת מחיר ולרשימה אין בהכרח פעולה פיננסית יחידה. מעטפת הקריאה שלהן תוגדר לפני החיבור.

### החלטות ושגיאות

- רק המקבל רואה את `recipient_fee`. בשלב האישור ממפים את `recipient_fee.quote_version` אל `fee_quote_version`. גרסת הצעת העמלה נפרדת מ־`row_version`.
- `PENDING_RECIPIENT` עם `status_reason=FEE_CHANGED` מחייב הצגת עלות מעודכנת ואישור חדש. אין לשלוח שוב את האישור הקודם.
- בסירוב מסוג [FinancialError](../financial_core/errors.py) שומרים את הקוד ומציגים רק מידע מורשה. `STALE_TERMS` ו־`INVALID_STATE` מחייבים רענון. `INVALID_INPUT` מחייב תיקון קלט. `NOT_AUTHORIZED` ו־`NOT_FOUND` אינם חושפים פרטים על ארנק אחר.
- ב־`INSUFFICIENT_FUNDS` ניתן להציג מקורות מימון לבחירה. ב־`LIMIT_EXCEEDED` אין להציע מימון כדרך לעקוף מגבלה.
- אם התשובה לפעולת כתיבה אבדה, בודקים את מצב הפעולה הקיימת. ביצירה חוזרת משתמשים באותו מפתח ובאותם פרטים. אין ליצור חיוב נוסף בגלל פסק זמן.

</div>
