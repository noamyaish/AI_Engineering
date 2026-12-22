CREATE TEMPORARY TABLE IF NOT EXISTS shopil_events (
  event_id STRING,
  kind STRING,
  event_time TIMESTAMP(3),
  product_id INT,
  amount_cents BIGINT,
  rating INT,
  `text` STRING,
  proc_time AS PROCTIME(),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'properties.bootstrap.servers' = 'kafka:19092',
  'format' = 'json',
  'json.timestamp-format.standard' = 'SQL',
  'topic' = 'shopil_20261222T180534Z_8cb1fd_events',
  'properties.group.id' = 'shopil_flink_20261222T180534Z_8cb1fd',
  'scan.startup.mode' = 'earliest-offset',
  'json.fail-on-missing-field' = 'true',
  'json.ignore-parse-errors' = 'false'
);
