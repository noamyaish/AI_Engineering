"""Part A + Part D (load & clean) evidence report.

Run from the repo root with the ETL venv:
    etl-course-demo/.venv/bin/python submission/etl_report.py

Steps: (1) load orders/customers/products + reviews with dlt, (2) dbt build (models + tests),
(3) exercise checker, (4) reload the SAME source again and prove there is no duplication,
(5) counts after every cleaning rule + reference values. Output -> submission/results/etl/.
"""
from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
ETL = ROOT / "etl-course-demo"
WAREHOUSE = ETL / "warehouse.duckdb"
OUT = ROOT / "submission" / "results" / "etl"
PY = sys.executable
checks: list[tuple[str, object, object]] = []


def run(cmd: list[str], cwd: Path, log: str) -> str:
    proc = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True)
    text = proc.stdout + proc.stderr
    (OUT / log).write_text(text, encoding="utf-8")
    if proc.returncode != 0:
        print(text[-3000:])
        raise SystemExit(f"command failed: {' '.join(cmd)}")
    return text


def counts(con: duckdb.DuckDBPyConnection) -> dict[str, int]:
    q = lambda sql: con.sql(sql).fetchone()[0]  # noqa: E731
    return {
        "raw.orders": q("select count(*) from raw.orders"),
        "raw.orders distinct order_id": q("select count(distinct order_id) from raw.orders"),
        "raw.customers": q("select count(*) from raw.customers"),
        "raw.products": q("select count(*) from raw.products"),
        "raw.reviews": q("select count(*) from raw.reviews"),
        "raw.reviews__tags": q("select count(*) from raw.reviews__tags"),
    }


def check(name: str, expected: object, actual: object) -> None:
    checks.append((name, expected, actual))
    print(f"  {'PASS' if expected == actual else 'FAIL'}  {name}: expected={expected} actual={actual}")


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    dbt = str(Path(PY).with_name("dbt"))

    print("[1] first load (dlt -> DuckDB raw)")
    run([PY, "pipelines/02_dlt_pipeline.py", "--offline"], ETL, "load_1_orders.log")
    run([PY, "pipelines/04_reviews_pipeline.py"], ETL, "load_1_reviews.log")
    with duckdb.connect(str(WAREHOUSE), read_only=True) as con:
        first = counts(con)

    print("[2] second load of the SAME source (orders: merge on order_id; reviews: replace)")
    run([PY, "pipelines/02_dlt_pipeline.py", "--offline"], ETL, "load_2_orders.log")
    run([PY, "pipelines/04_reviews_pipeline.py"], ETL, "load_2_reviews.log")
    with duckdb.connect(str(WAREHOUSE), read_only=True) as con:
        second = counts(con)
    for key in first:
        check(f"reload does not duplicate {key}", first[key], second[key])

    print("[3] dbt build (models + tests) and exercise checker")
    dbt_out = run([dbt, "build", "--profiles-dir", "."], ETL / "dbt_project", "dbt_build.log")
    summary = re.sub(r"\x1b\[[0-9;]*m", "", next((line for line in dbt_out.splitlines() if "PASS=" in line), ""))
    check("dbt build has no errors", True, "ERROR=0" in summary)
    checker = run([PY, "exercises/check_exercise.py", "1", "2", "3"], ETL, "check_exercise.log")
    check("exercise checker 14/14", True, "14/14" in checker)

    print("[4] counts after every cleaning rule (same logic as stg_reviews)")
    with duckdb.connect(str(WAREHOUSE), read_only=True) as con:
        rule_sql = {
            "0_source": "select count(*) from raw.reviews",
            "1_rating_1_to_5": "select count(*) from raw.reviews where try_cast(rating as integer) between 1 and 5",
            "2_non_empty_text": """select count(*) from raw.reviews where try_cast(rating as integer) between 1 and 5
                                   and nullif(trim(cast(text as varchar)), '') is not null""",
            "3_dedup_earliest_valid": """select count(*) from (select * from raw.reviews
                                   where try_cast(rating as integer) between 1 and 5
                                   and nullif(trim(cast(text as varchar)), '') is not null
                                   qualify row_number() over (partition by review_id order by cast(created_at as timestamp)) = 1)""",
            "stg_reviews (dbt)": "select count(*) from staging.stg_reviews",
        }
        rules = {k: con.sql(v).fetchone()[0] for k, v in rule_sql.items()}
        # Verify the kept ids are exactly the earliest valid version of each review_id
        expected_ids = {r[0] for r in con.sql("""
            select review_id from raw.reviews where try_cast(rating as integer) between 1 and 5
            and nullif(trim(cast(text as varchar)), '') is not null group by review_id""").fetchall()}
        kept = con.sql("select review_id, created_at from staging.stg_reviews order by review_id").fetchall()
        earliest_ok = con.sql("""
            select count(*) from staging.stg_reviews s join (
                select review_id, min(cast(created_at as timestamp)) as first_ts from raw.reviews
                where try_cast(rating as integer) between 1 and 5 and nullif(trim(cast(text as varchar)), '') is not null
                group by review_id) f using (review_id)
            where s.created_at = f.first_ts""").fetchone()[0]
        dup_ids = [r[0] for r in con.sql(
            "select review_id from raw.reviews group by review_id having count(*) > 1 order by 1").fetchall()]
        removed_rating = [r[0] for r in con.sql("""select review_id from raw.reviews
            where try_cast(rating as integer) is null or try_cast(rating as integer) not between 1 and 5 order by 1""").fetchall()]
        removed_text = [r[0] for r in con.sql("""select review_id from raw.reviews
            where try_cast(rating as integer) between 1 and 5 and nullif(trim(cast(text as varchar)), '') is null
            order by 1""").fetchall()]

        ref = con.sql("""select
            (select count(*) from staging.stg_orders) as stg_orders,
            (select count(*) from marts.fct_orders) as fct_orders,
            (select count(*) from marts.fct_orders where status = 'paid') as paid_orders,
            (select round(sum(amount), 2) from marts.fct_orders where status = 'paid') as paid_revenue,
            (select count(*) from marts.mart_product_reviews) as mart_products,
            (select count(distinct product_id) from marts.mart_product_reviews) as mart_distinct_products,
            (select round(sum(revenue), 2) from marts.mart_product_reviews) as mart_revenue_sum
        """).fetchone()
        products = con.sql("select * from marts.mart_product_reviews order by product_id").fetchdf()

    check("raw.orders", 600, first["raw.orders"])
    check("stg_orders", 600, ref[0])
    check("fct_orders (valid)", 549, ref[1])
    check("paid orders", 402, ref[2])
    check("paid revenue ILS", 97210.10, float(ref[3]))
    check("review counts after each rule", [310, 304, 298, 289],
          [rules["0_source"], rules["1_rating_1_to_5"], rules["2_non_empty_text"], rules["3_dedup_earliest_valid"]])
    check("stg_reviews == manual rule chain", rules["3_dedup_earliest_valid"], rules["stg_reviews (dbt)"])
    check("kept review_ids == distinct valid review_ids", sorted(expected_ids), [k[0] for k in kept])
    check("every kept review is the earliest valid version", len(kept), earliest_ok)
    check("mart_product_reviews: 8 rows, unique product_id", [8, 8], [ref[4], ref[5]])
    check("sum(mart revenue) == paid revenue (no fan-out from reviews join)", float(ref[3]), float(ref[6]))

    products.to_csv(OUT / "mart_product_reviews.csv", index=False)
    report = {"load_1": first, "load_2": second, "review_rule_counts": rules,
              "duplicate_review_ids_in_source": dup_ids, "removed_by_rating_rule": removed_rating,
              "removed_by_empty_text_rule": removed_text, "dbt_summary": summary.strip(),
              "reference": dict(zip(["stg_orders", "fct_orders", "paid_orders", "paid_revenue_ils",
                                     "mart_products", "mart_distinct_products", "mart_revenue_sum"],
                                    [float(x) if not isinstance(x, int) else x for x in ref]))}
    (OUT / "etl_report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str), encoding="utf-8")

    passed = sum(e == a for _, e, a in checks)
    md = ["# ETL load & clean report", "", f"**{passed}/{len(checks)} checks passed** — dbt: `{summary.strip()}`", "",
          "## Reload (same source twice)", "", "| table | load 1 | load 2 |", "|---|---|---|"]
    md += [f"| {k} | {first[k]} | {second[k]} |" for k in first]
    md += ["", "## Reviews after every rule", "", "| step | rows |", "|---|---|"]
    md += [f"| {k} | {v} |" for k, v in rules.items()]
    md += ["", f"- removed by rating rule (ids): `{removed_rating}`",
           f"- removed by empty-text rule (ids): `{removed_text}`",
           f"- duplicated review_id in source: `{dup_ids}`", "",
           "## mart_product_reviews", "", products.to_markdown(index=False), "",
           "## All checks", "", "| check | expected | actual | pass |", "|---|---|---|---|"]
    md += [f"| {n} | `{str(e)[:80]}` | `{str(a)[:80]}` | {'✅' if e == a else '❌'} |" for n, e, a in checks]
    (OUT / "summary.md").write_text("\n".join(md) + "\n", encoding="utf-8")
    print(f"\n{passed}/{len(checks)} checks passed -> {OUT.relative_to(ROOT)}")
    return 0 if passed == len(checks) else 1


if __name__ == "__main__":
    raise SystemExit(main())
