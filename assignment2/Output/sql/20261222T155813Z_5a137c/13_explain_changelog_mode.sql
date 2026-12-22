EXPLAIN CHANGELOG_MODE STATEMENT SET
BEGIN
INSERT INTO sink_metrics_1m
SELECT 'metrics_1m' AS result_type, window_start, window_end, window_size_seconds, product_id,
  order_count, order_amount_cents, review_count, negative_review_count,
  avg_rating, negative_review_pct
FROM shopil_metrics_1m;
INSERT INTO sink_metrics_5m
SELECT 'metrics_5m' AS result_type, window_start, window_end, window_size_seconds, product_id,
  order_count, order_amount_cents, review_count, negative_review_count,
  avg_rating, negative_review_pct
FROM shopil_metrics_5m;
INSERT INTO sink_top2_1m
SELECT 'top2_1m' AS result_type, window_start, window_end, window_size_seconds, product_id,
  order_count, order_amount_cents, review_count, negative_review_count,
  avg_rating, negative_review_pct, `rank`
FROM shopil_top2_1m;
INSERT INTO sink_alerts_1m
SELECT 'alerts_1m' AS result_type, window_start, window_end, window_size_seconds, product_id,
  order_count, order_amount_cents, review_count, negative_review_count,
  avg_rating, negative_review_pct, alert_type, negative_review_threshold
FROM shopil_alerts_1m;
END;
