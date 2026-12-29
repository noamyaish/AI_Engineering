# Bit AI – Final project

<div dir="rtl">

אב־טיפוס לימודי של מערכת תשלומים דמוית ביט: העברות באישור המקבל, משיכות, פיקדונות, זיהוי הונאות, הצעות ללקוח ודוחות מנהל. כל הכסף, הלקוחות והכרטיסים מדומים.

## התקנה והרצה

נדרשים Docker ו־[uv](https://docs.astral.sh/uv/).

</div>

```bash
cp .env.example .env
docker compose up -d --wait
uv venv --python 3.13
uv pip install -r requirements.txt
.venv/bin/python -m database.load_data
.venv/bin/python -m pytest --ignore=tests/mcp_server
```

<div dir="rtl">

ב־Windows משתמשים ב־`.venv\Scripts\python` במקום `.venv/bin/python`. הרצת שרת ה־MCP והבדיקות שלו מתוארת ב[חוזה שרת MCP](docs/mcp_contract.md).

## מה קיים כרגע

| רכיב | תיקיות | מסמך |
|---|---|---|
| מסד נתונים וליבה פיננסית | `database/`, `financial_core/`, `payments/`, `wallet/`, `deposits/`, `billing/` | [הליבה הפיננסית](docs/financial_core.md), [חוזה מסד הנתונים](docs/database_contract.md) |
| שרת MCP ראשוני עם נתוני דמה | `mcp_server/` | [חוזה שרת MCP](docs/mcp_contract.md), [ארכיטקטורת הסוכנים](docs/agent_architecture.md) |
| נתוני הקורס | `data/` | [נתוני בסיס](data/base_data/README_HE.md), [הרחבה](data/data_extension/README_HE.md), [הונאה](data/fraud_data/README_FRAUD_HE.md) |

סיסמאות ומפתחות נשמרים רק ב־`.env`, שאינו נכנס ל־git.

</div>
