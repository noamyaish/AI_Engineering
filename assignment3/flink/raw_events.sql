-- Stage 2: raw layer. Every record on bank.service.events is kept exactly as
-- received (payload text + Kafka coordinates), plus a few fields extracted for
-- lookup. No validation, deduplication or state here: the curated tables of
-- stage 3 read this table, so a malformed or duplicate record is never lost.
--
-- Statements are separated by a line containing only ";". The Iceberg catalog
-- `lake` (Polaris, principal flink_writer) is created by league/pipeline.py,
-- because it needs credentials from .env.

CREATE TEMPORARY TABLE kafka_service_events (
  kafka_key        STRING,
  payload          STRING,
  kafka_topic      STRING           METADATA FROM 'topic'     VIRTUAL,
  kafka_partition  INT              METADATA FROM 'partition' VIRTUAL,
  kafka_offset     BIGINT           METADATA FROM 'offset'    VIRTUAL,
  kafka_timestamp  TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL
) WITH (
  'connector' = 'kafka',
  'topic' = 'bank.service.events',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'a3-raw-service-events',
  -- Resume from the offsets committed at the last checkpoint; first run reads everything.
  'scan.startup.mode' = 'group-offsets',
  'properties.auto.offset.reset' = 'earliest',
  'key.format' = 'raw',
  'key.fields' = 'kafka_key',
  'value.format' = 'raw',
  'value.fields-include' = 'EXCEPT_KEY'
)
;
CREATE TABLE IF NOT EXISTS lake.bank_service.service_events_raw (
  kafka_topic       STRING,
  kafka_partition   INT,
  kafka_offset      BIGINT,
  kafka_timestamp   TIMESTAMP_LTZ(3),
  kafka_key         STRING,
  payload           STRING,
  event_id          STRING,
  service_id        STRING,
  team_id           STRING,
  case_id           STRING,
  event_type        STRING,
  event_version     INT,
  occurred_at       STRING,
  flink_received_at TIMESTAMP_LTZ(3)
) WITH (
  'format-version' = '2',
  'write.format.default' = 'parquet',
  'write.parquet.compression-codec' = 'zstd'
)
;
INSERT INTO lake.bank_service.service_events_raw
SELECT
  kafka_topic,
  kafka_partition,
  kafka_offset,
  kafka_timestamp,
  kafka_key,
  payload,
  JSON_VALUE(payload, '$.event_id'),
  JSON_VALUE(payload, '$.service_id'),
  JSON_VALUE(payload, '$.team_id'),
  JSON_VALUE(payload, '$.case_id'),
  JSON_VALUE(payload, '$.event_type'),
  JSON_VALUE(payload, '$.event_version' RETURNING INT),
  JSON_VALUE(payload, '$.occurred_at'),
  CURRENT_TIMESTAMP
FROM kafka_service_events
