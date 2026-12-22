CREATE TEMPORARY TABLE IF NOT EXISTS sink_alerts_1m (
  result_type STRING,
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  window_size_seconds INT,
  product_id INT,
  order_count BIGINT,
  order_amount_cents BIGINT,
  review_count BIGINT,
  negative_review_count BIGINT,
  avg_rating DECIMAL(6, 2),
  negative_review_pct DECIMAL(6, 2),
  alert_type STRING,
  negative_review_threshold INT
) WITH (
  'connector' = 'kafka',
  'properties.bootstrap.servers' = 'kafka:19092',
  'format' = 'json',
  'json.timestamp-format.standard' = 'SQL',
  'json.encode.decimal-as-plain-number' = 'true',
  'sink.delivery-guarantee' = 'at-least-once',
  'topic' = 'shopil_20261222T155813Z_5a137c_alerts_1m'
);
