CREATE TEMPORARY VIEW shopil_metrics_5m AS
SELECT
  window_start,
  window_end,
  CAST(300 AS INT) AS window_size_seconds,
  product_id,
  order_count,
  order_amount_cents,
  review_count,
  negative_review_count,
  CASE WHEN review_count > 0
       THEN CAST(ROUND(CAST(rating_sum AS DECIMAL(18, 6)) / review_count, 2) AS DECIMAL(6, 2))
  END AS avg_rating,
  CASE WHEN review_count > 0
       THEN CAST(ROUND(CAST(negative_review_count AS DECIMAL(18, 6)) * 100 / review_count, 2) AS DECIMAL(6, 2))
  END AS negative_review_pct
FROM (
  SELECT
    window_start,
    window_end,
    product_id,
    CAST(SUM(CASE WHEN kind = 'order' THEN 1 ELSE 0 END) AS BIGINT) AS order_count,
    CAST(COALESCE(SUM(CASE WHEN kind = 'order' THEN amount_cents END), 0) AS BIGINT) AS order_amount_cents,
    CAST(SUM(CASE WHEN kind = 'review' THEN 1 ELSE 0 END) AS BIGINT) AS review_count,
    CAST(SUM(CASE WHEN kind = 'review' AND rating <= 2 THEN 1 ELSE 0 END) AS BIGINT) AS negative_review_count,
    CAST(SUM(CASE WHEN kind = 'review' THEN rating END) AS BIGINT) AS rating_sum
  FROM TABLE(
    TUMBLE(TABLE shopil_valid_events, DESCRIPTOR(event_time), INTERVAL '5' MINUTE)
  )
  GROUP BY window_start, window_end, product_id
);
