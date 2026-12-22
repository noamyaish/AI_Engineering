CREATE TEMPORARY TABLE IF NOT EXISTS lesson_windows (
  window_start TIMESTAMP(3),
  window_end TIMESTAMP(3),
  wiki STRING,
  edits BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'flink_lesson_20261222102926_dc7830_windows',
  'properties.bootstrap.servers' = 'kafka:19092',
  'format' = 'json',
  'json.timestamp-format.standard' = 'SQL',
  'sink.delivery-guarantee' = 'at-least-once'
);
