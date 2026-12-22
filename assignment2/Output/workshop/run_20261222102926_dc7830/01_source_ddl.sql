CREATE TEMPORARY TABLE IF NOT EXISTS lesson_events (
  event_id STRING,
  wiki STRING,
  bot BOOLEAN,
  event_time TIMESTAMP(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'flink_lesson_20261222102926_dc7830_events',
  'properties.bootstrap.servers' = 'kafka:19092',
  'properties.group.id' = 'flink_lesson_20261222102926_dc7830',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.timestamp-format.standard' = 'SQL',
  'json.fail-on-missing-field' = 'true',
  'json.ignore-parse-errors' = 'false'
);
