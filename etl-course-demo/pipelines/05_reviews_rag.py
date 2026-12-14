"""
תרגיל כיתה - שלב 4: מהמחסן ל-Vector DB
=========================================
המשימה:
  1. לקרוא את הביקורות הנקיות מ-staging.stg_reviews (+ שם המוצר מ-staging.stg_products)
  2. ליצור embedding לכל ביקורת ולטעון ל-LanceDB, טבלה בשם reviews, עם העמודות:
     review_id, product_id, product_name, rating, review_text, vector
  3. לחפש "על מה לקוחות מתלוננים?" - רק בביקורות עם rating <= 2

הרצה:  python pipelines/05_reviews_rag.py
       python pipelines/05_reviews_rag.py --query "על מה לקוחות מתלוננים?"
בדיקה: python exercises/check_exercise.py 4
"""
import argparse
import importlib.util
from pathlib import Path

import duckdb
import lancedb

ROOT = Path(__file__).resolve().parent.parent
WAREHOUSE = ROOT / "warehouse.duckdb"
DB_DIR = ROOT / "lancedb"
TABLE = "reviews"

# שימוש חוזר ב-Embedder מהמודול של ה-RAG (מוכן, לא צריך לגעת)
_spec = importlib.util.spec_from_file_location("rag", ROOT / "pipelines" / "03_rag_pipeline.py")
rag = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(rag)


def extract_reviews() -> list[dict]:
    # TODO: duckdb.connect(str(WAREHOUSE), read_only=True) ושאילתת SQL שמחזירה רשימת dict-ים
    ...
    with duckdb.connect(str(WAREHOUSE), read_only=True) as con:
        cur = con.execute("""
            select
                r.review_id,
                r.product_id,
                p.product_name,
                r.rating,
                r.review_text
            from staging.stg_reviews r
            join staging.stg_products p on r.product_id = p.product_id
            order by r.review_id
        """)
        cols = [desc[0] for desc in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]


def index(embedder) -> int:
    reviews = extract_reviews()
    texts = [f"{r['product_name']}: {r['review_text']}" for r in reviews]
    vectors = embedder(texts)
    records = [
        {**review, "vector": v.tolist() if hasattr(v, "tolist") else list(v)}
        for review, v in zip(reviews, vectors)
    ]
    db = lancedb.connect(str(DB_DIR))
    db.create_table(TABLE, data=records, mode="overwrite")
    return len(records)
    # TODO: vectors = embedder([...טקסטים...])   (רמז: שם מוצר + טקסט הביקורת נותן הקשר טוב יותר)
    # TODO: records = [{**review, "vector": v.tolist()} ...]
    # TODO: lancedb.connect(...).create_table(TABLE, data=records, mode="overwrite")
    ...


def query(embedder, text: str, max_rating: int = 2, k: int = 5) -> list[dict]:
    table = lancedb.connect(str(DB_DIR)).open_table(TABLE)
    qvec = embedder([text])[0].tolist()
    return (
        table.search(qvec)
        .where(f"rating <= {max_rating}", prefilter=True)
        .limit(k)
        .to_list()
    )
    # TODO: table.search(qvec) + סינון rating <= max_rating (רמז: .where(..., prefilter=True)) + limit(k)
    ...


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--query")
    ap.add_argument("--fake-embeddings", action="store_true")
    args = ap.parse_args()
    embedder = rag.Embedder(fake=args.fake_embeddings)

    if args.query:
        for h in query(embedder, args.query):
            print(f"⭐{h['rating']} [{h['product_name']}] {h['review_text']}")
    else:
        print("indexed reviews:", index(embedder))


if __name__ == "__main__":
    main()
