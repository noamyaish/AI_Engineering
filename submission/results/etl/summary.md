# ETL load & clean report

**19/19 checks passed** — dbt: `13:40:23  Done. PASS=25 WARN=1 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=26`

## Reload (same source twice)

| table | load 1 | load 2 |
|---|---|---|
| raw.orders | 600 | 600 |
| raw.orders distinct order_id | 600 | 600 |
| raw.customers | 128 | 128 |
| raw.products | 8 | 8 |
| raw.reviews | 310 | 310 |
| raw.reviews__tags | 284 | 284 |

## Reviews after every rule

| step | rows |
|---|---|
| 0_source | 310 |
| 1_rating_1_to_5 | 304 |
| 2_non_empty_text | 298 |
| 3_dedup_earliest_valid | 289 |
| stg_reviews (dbt) | 289 |

- removed by rating rule (ids): `[26, 87, 134, 135, 206, 220]`
- removed by empty-text rule (ids): `[8, 223, 233, 254, 254, 270]`
- duplicated review_id in source: `[61, 67, 98, 105, 115, 137, 148, 196, 221, 254]`

## mart_product_reviews

|   product_id | product_name     | category   |   review_count |   avg_rating |   negative_reviews |   paid_orders |   revenue |
|-------------:|:-----------------|:-----------|---------------:|-------------:|-------------------:|--------------:|----------:|
|            1 | אוזניות אלחוטיות | אלקטרוניקה |             29 |         3.69 |                  6 |            44 |   19544   |
|            2 | מקלדת מכנית      | אלקטרוניקה |             36 |         3.78 |                  6 |            51 |   26622   |
|            3 | בקבוק מים תרמי   | בית        |             39 |         3.95 |                  7 |            42 |    5214.2 |
|            4 | תיק גב למחשב     | אביזרים    |             33 |         3.7  |                  7 |            54 |   16717   |
|            5 | מטען מהיר USB-C  | אלקטרוניקה |             42 |         3.52 |                  8 |            56 |    8925   |
|            6 | ספל קרמיקה       | בית        |             41 |         3.71 |                  9 |            56 |    3542.9 |
|            7 | עכבר ארגונומי    | אלקטרוניקה |             32 |         3.81 |                  6 |            47 |   12338   |
|            8 | מעמד לטלפון      | אביזרים    |             37 |         3.38 |                  7 |            52 |    4307   |

## All checks

| check | expected | actual | pass |
|---|---|---|---|
| reload does not duplicate raw.orders | `600` | `600` | ✅ |
| reload does not duplicate raw.orders distinct order_id | `600` | `600` | ✅ |
| reload does not duplicate raw.customers | `128` | `128` | ✅ |
| reload does not duplicate raw.products | `8` | `8` | ✅ |
| reload does not duplicate raw.reviews | `310` | `310` | ✅ |
| reload does not duplicate raw.reviews__tags | `284` | `284` | ✅ |
| dbt build has no errors | `True` | `True` | ✅ |
| exercise checker 14/14 | `True` | `True` | ✅ |
| raw.orders | `600` | `600` | ✅ |
| stg_orders | `600` | `600` | ✅ |
| fct_orders (valid) | `549` | `549` | ✅ |
| paid orders | `402` | `402` | ✅ |
| paid revenue ILS | `97210.1` | `97210.1` | ✅ |
| review counts after each rule | `[310, 304, 298, 289]` | `[310, 304, 298, 289]` | ✅ |
| stg_reviews == manual rule chain | `289` | `289` | ✅ |
| kept review_ids == distinct valid review_ids | `[1, 2, 3, 4, 5, 6, 7, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23,` | `[1, 2, 3, 4, 5, 6, 7, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23,` | ✅ |
| every kept review is the earliest valid version | `289` | `289` | ✅ |
| mart_product_reviews: 8 rows, unique product_id | `[8, 8]` | `[8, 8]` | ✅ |
| sum(mart revenue) == paid revenue (no fan-out from reviews join) | `97210.1` | `97210.1` | ✅ |
