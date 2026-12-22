CREATE TEMPORARY VIEW shopil_alerts_1m AS
SELECT window_start, window_end, window_size_seconds, product_id,
  order_count, order_amount_cents, review_count, negative_review_count,
  avg_rating, negative_review_pct,
  'negative_reviews' AS alert_type,
  CAST(3 AS INT) AS negative_review_threshold
FROM shopil_metrics_1m
WHERE negative_review_count >= 3;
