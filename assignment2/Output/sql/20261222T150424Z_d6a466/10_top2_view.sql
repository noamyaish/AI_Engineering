CREATE TEMPORARY VIEW shopil_top2_1m AS
SELECT window_start, window_end, window_size_seconds, product_id,
  order_count, order_amount_cents, review_count, negative_review_count,
  avg_rating, negative_review_pct, CAST(row_num AS INT) AS `rank`
FROM (
  SELECT *,
    ROW_NUMBER() OVER (
      PARTITION BY window_start, window_end
      ORDER BY order_amount_cents DESC, product_id ASC
    ) AS row_num
  FROM shopil_metrics_1m
  WHERE order_count > 0
)
WHERE row_num <= 2;
