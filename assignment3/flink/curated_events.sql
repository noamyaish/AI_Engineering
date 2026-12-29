-- Stage 3: curated layer. Reads bank.service.events with its own consumer
-- group, validates structure + ownership, removes duplicates and keeps the
-- current state per service. Five sinks in ONE job (statement set):
--
--   service_events           upsert  valid events, first copy of each event_id (PK event_id)
--   service_current          upsert  one row per service_id, state by version
--   service_events_rejected  upsert  every rejected record + reason (PK partition, offset)
--   kafka bank.service.rejected      the same rejects as a Kafka feed
--   event_id_quality         upsert  event_ids seen more than once
--
-- ${...} placeholders are filled by league/curated.py from data/hierarchy.json
-- and the case pack (validated, characters [A-Za-z0-9_/-] only). The lookups
-- replace streaming joins: a join with a dimension table could emit and then
-- retract "not found", which an append-only Kafka sink cannot take.
--
-- Policies (also in README, proven by league/stage3_e2e.py):
--   * same event_id resent          -> first copy kept, later copies ignored
--   * same event_id, other content   -> first copy kept; flagged in event_id_quality
--   * missing/invalid field          -> rejected with a reason code, never fixed by guessing
--   * late event with an old version -> stored in history, does NOT change status
--   * no watermark: state is ordered by event_version, not by time windows
--
-- Statements are separated by a line containing only ";".

CREATE TEMPORARY TABLE kafka_service_events_curated (
  kafka_key        STRING,
  payload          STRING,
  kafka_partition  INT              METADATA FROM 'partition' VIRTUAL,
  kafka_offset     BIGINT           METADATA FROM 'offset'    VIRTUAL,
  kafka_timestamp  TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,
  proc_time AS PROCTIME()
) WITH (
  'connector' = 'kafka',
  'topic' = 'bank.service.events',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'a3-curated-service-events',
  -- Restore from a checkpoint/savepoint uses the offsets in that state. A start
  -- WITHOUT state (e.g. JobManager lost) must rebuild dedup and service state,
  -- so it replays the topic from the beginning; every Iceberg sink below is an
  -- upsert on a business key, so the replay gives the same tables.
  'scan.startup.mode' = 'earliest-offset',
  'key.format' = 'raw',
  'key.fields' = 'kafka_key',
  'value.format' = 'raw',
  'value.fields-include' = 'EXCEPT_KEY'
)
;
-- Shared reject feed for both curated jobs: source_topic + source partition /
-- offset identify the original record; record_id is event_id or message_id.
CREATE TEMPORARY TABLE kafka_service_rejected (
  kafka_key       STRING,
  source_topic    STRING,
  reason_code     STRING,
  reason_detail   STRING,
  record_id       STRING,
  team_id         STRING,
  source_partition INT,
  source_offset   BIGINT,
  payload         STRING,
  rejected_at     TIMESTAMP_LTZ(3)
) WITH (
  'connector' = 'kafka',
  'topic' = 'bank.service.rejected',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'raw',
  'key.fields' = 'kafka_key',
  'value.format' = 'json',
  'value.json.timestamp-format.standard' = 'ISO-8601',
  'value.fields-include' = 'ALL',
  -- The Iceberg copy is the exactly-once record of rejects; the topic is an
  -- alert feed, so a replay after a failure may repeat a message there.
  'sink.delivery-guarantee' = 'at-least-once'
)
;
CREATE TABLE IF NOT EXISTS lake.bank_service.service_events (
  event_id          STRING,
  service_id        STRING,
  case_id           STRING,
  team_id           STRING,
  branch_id         STRING,
  manager_id        STRING,
  representative_id STRING,
  customer_id       STRING,
  event_type        STRING,
  event_version     INT,
  occurred_at       TIMESTAMP_LTZ(3),
  ingested_at       TIMESTAMP_LTZ(3),
  service_type      STRING,
  priority          STRING,
  channel           STRING,
  status            STRING,
  content_hash      STRING,
  kafka_partition   INT,
  kafka_offset      BIGINT,
  kafka_timestamp   TIMESTAMP_LTZ(3),
  PRIMARY KEY (event_id) NOT ENFORCED
) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true',
  'write.format.default' = 'parquet',
  'write.parquet.compression-codec' = 'zstd'
)
;
CREATE TABLE IF NOT EXISTS lake.bank_service.service_current (
  service_id            STRING,
  team_id               STRING,
  case_id               STRING,
  branch_id             STRING,
  manager_id            STRING,
  representative_id     STRING,
  customer_id           STRING,
  service_type          STRING,
  priority              STRING,
  channel               STRING,
  opening_event_id      STRING,
  opening_version       INT,
  state_version         INT,
  status                STRING,
  last_event_id         STRING,
  last_event_type       STRING,
  last_occurred_at      TIMESTAMP_LTZ(3),
  opened_at             TIMESTAMP_LTZ(3),
  first_response_at     TIMESTAMP_LTZ(3),
  is_closed             BOOLEAN,
  closure_event_id      STRING,
  closure_version       INT,
  closed_at             TIMESTAMP_LTZ(3),
  reopen_count          INT,
  event_count           BIGINT,
  distinct_versions     BIGINT,
  ownership_variants    BIGINT,
  updated_at            TIMESTAMP_LTZ(3),
  PRIMARY KEY (service_id) NOT ENFORCED
) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true',
  'write.format.default' = 'parquet'
)
;
CREATE TABLE IF NOT EXISTS lake.bank_service.service_events_rejected (
  reason_code       STRING,
  reason_detail     STRING,
  event_id          STRING,
  service_id        STRING,
  team_id           STRING,
  kafka_key         STRING,
  kafka_partition   INT,
  kafka_offset      BIGINT,
  kafka_timestamp   TIMESTAMP_LTZ(3),
  payload           STRING,
  rejected_at       TIMESTAMP_LTZ(3),
  -- One row per bad source record, also after a replay.
  PRIMARY KEY (kafka_partition, kafka_offset) NOT ENFORCED
) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true',
  'write.format.default' = 'parquet'
)
;
CREATE TABLE IF NOT EXISTS lake.bank_service.event_id_quality (
  event_id           STRING,
  copies             BIGINT,
  distinct_contents  BIGINT,
  first_seen_at      TIMESTAMP_LTZ(3),
  last_seen_at       TIMESTAMP_LTZ(3),
  PRIMARY KEY (event_id) NOT ENFORCED
) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true',
  'write.format.default' = 'parquet'
)
;
CREATE TEMPORARY VIEW parsed_events AS
SELECT
  kafka_key, payload, kafka_partition, kafka_offset, kafka_timestamp, proc_time,
  payload IS JSON OBJECT AS is_json,
  JSON_VALUE(payload, '$.schema_version')    AS schema_version,
  JSON_VALUE(payload, '$.event_id')          AS event_id,
  JSON_VALUE(payload, '$.service_id')        AS service_id,
  JSON_VALUE(payload, '$.case_id')           AS case_id,
  JSON_VALUE(payload, '$.team_id')           AS team_id,
  JSON_VALUE(payload, '$.branch_id')         AS branch_id,
  JSON_VALUE(payload, '$.manager_id')        AS manager_id,
  JSON_VALUE(payload, '$.representative_id') AS representative_id,
  JSON_VALUE(payload, '$.customer_id')       AS customer_id,
  JSON_VALUE(payload, '$.event_type')        AS event_type,
  JSON_VALUE(payload, '$.event_version')     AS event_version_s,
  JSON_VALUE(payload, '$.occurred_at')       AS occurred_at_s,
  JSON_VALUE(payload, '$.ingested_at')       AS ingested_at_s,
  JSON_VALUE(payload, '$.service_type')      AS service_type,
  JSON_VALUE(payload, '$.priority')          AS priority,
  JSON_VALUE(payload, '$.channel')           AS channel,
  JSON_VALUE(payload, '$.status')            AS status,
  TRY_CAST(REPLACE(REPLACE(JSON_VALUE(payload, '$.occurred_at'), 'T', ' '), 'Z', '') AS TIMESTAMP(3)) AS occurred_ts,
  TRY_CAST(REPLACE(REPLACE(JSON_VALUE(payload, '$.ingested_at'), 'T', ' '), 'Z', '') AS TIMESTAMP(3)) AS ingested_ts
FROM kafka_service_events_curated
;
CREATE TEMPORARY VIEW checked_events AS
SELECT *,
  CASE
    WHEN payload IS NULL OR NOT is_json THEN 'INVALID_JSON'
    WHEN schema_version IS NULL OR event_id IS NULL OR service_id IS NULL OR case_id IS NULL
      OR team_id IS NULL OR branch_id IS NULL OR manager_id IS NULL OR representative_id IS NULL
      OR customer_id IS NULL OR event_type IS NULL OR event_version_s IS NULL OR occurred_at_s IS NULL
      OR ingested_at_s IS NULL OR service_type IS NULL OR priority IS NULL OR channel IS NULL
      OR status IS NULL THEN 'MISSING_FIELD'
    WHEN schema_version <> '1' THEN 'UNSUPPORTED_SCHEMA_VERSION'
    WHEN NOT (REGEXP(event_id, '^T[0-9]{2}-E[0-9]{4,}$') AND REGEXP(service_id, '^T[0-9]{2}-S[0-9]{4,}$')
      AND REGEXP(team_id, '^T[0-9]{2}$') AND REGEXP(branch_id, '^[0-9]{3}$')
      AND REGEXP(manager_id, '^M[0-9]{3}$') AND REGEXP(representative_id, '^R[0-9]{3}[A-Z]$')
      AND REGEXP(customer_id, '^C[0-9]{3}[A-Z]$') AND REGEXP(case_id, '^CASE-[0-9]{2}$')) THEN 'INVALID_ID'
    WHEN SUBSTRING(event_id FROM 1 FOR 3) <> team_id OR SUBSTRING(service_id FROM 1 FOR 3) <> team_id
      THEN 'ID_TEAM_MISMATCH'
    WHEN event_type NOT IN ('service_opened', 'first_response', 'status_changed', 'service_reopened',
      'documentation_added') THEN 'INVALID_EVENT_TYPE'
    WHEN status NOT IN ('open', 'in_progress', 'resolved', 'closed') THEN 'INVALID_STATUS'
    WHEN event_type IN ('service_opened', 'service_reopened') AND status <> 'open' THEN 'INVALID_STATUS'
    WHEN priority NOT IN ('normal', 'high', 'urgent') OR channel NOT IN ('chat', 'phone', 'branch', 'email', 'app')
      THEN 'INVALID_FIELD_VALUE'
    WHEN NOT REGEXP(event_version_s, '^[1-9][0-9]{0,8}$') THEN 'INVALID_VERSION'
    WHEN NOT REGEXP(occurred_at_s, '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?Z$')
      OR NOT REGEXP(ingested_at_s, '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?Z$')
      OR occurred_ts IS NULL OR ingested_ts IS NULL THEN 'INVALID_TIMESTAMP'
    WHEN POSITION(CONCAT('|', case_id, '|') IN '${CASE_KEYS}') = 0 THEN 'UNKNOWN_CASE'
    WHEN POSITION(CONCAT('|', case_id, '/', service_type, '/', priority, '|') IN '${CASE_ATTR_KEYS}') = 0
      THEN 'CASE_ATTRIBUTE_MISMATCH'
    WHEN POSITION(CONCAT('|', team_id, '|') IN '${TEAM_KEYS}') = 0 THEN 'UNKNOWN_TEAM'
    WHEN POSITION(CONCAT('|', team_id, '/', branch_id, '|') IN '${BRANCH_KEYS}') = 0 THEN 'BRANCH_TEAM_MISMATCH'
    WHEN POSITION(CONCAT('|', branch_id, '/', manager_id, '|') IN '${MANAGER_KEYS}') = 0
      THEN 'MANAGER_BRANCH_MISMATCH'
    WHEN POSITION(CONCAT('|', branch_id, '/', manager_id, '/', representative_id, '|') IN '${REP_KEYS}') = 0
      THEN 'REPRESENTATIVE_OWNERSHIP_MISMATCH'
    WHEN POSITION(CONCAT('|', branch_id, '/', customer_id, '|') IN '${CUSTOMER_KEYS}') = 0
      THEN 'CUSTOMER_BRANCH_MISMATCH'
    ELSE CAST(NULL AS STRING)
  END AS reject_reason
FROM parsed_events
;
CREATE TEMPORARY VIEW valid_events AS
SELECT
  event_id, service_id, case_id, team_id, branch_id, manager_id, representative_id, customer_id,
  event_type, CAST(event_version_s AS INT) AS event_version,
  CAST(occurred_ts AS TIMESTAMP_LTZ(3)) AS occurred_at,
  CAST(ingested_ts AS TIMESTAMP_LTZ(3)) AS ingested_at,
  service_type, priority, channel, status, occurred_ts,
  -- Business content only: ingested_at is excluded, so a resend that differs
  -- only in transport time still counts as the same content.
  MD5(CONCAT_WS('|', event_id, service_id, case_id, team_id, branch_id, manager_id, representative_id,
    customer_id, event_type, event_version_s, DATE_FORMAT(occurred_ts, 'yyyy-MM-dd HH:mm:ss.SSS'),
    service_type, priority, channel, status)) AS content_hash,
  kafka_partition, kafka_offset, kafka_timestamp, proc_time
FROM checked_events
WHERE reject_reason IS NULL
;
CREATE TEMPORARY VIEW deduped_events AS
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proc_time ASC) AS rn
  FROM valid_events
) WHERE rn = 1
;
CREATE TEMPORARY VIEW rejected_events AS
SELECT
  reject_reason AS reason_code,
  CASE reject_reason
    WHEN 'MISSING_FIELD' THEN CONCAT('missing: ', CONCAT_WS(',',
      IF(schema_version IS NULL, 'schema_version', CAST(NULL AS STRING)),
      IF(event_id IS NULL, 'event_id', CAST(NULL AS STRING)),
      IF(service_id IS NULL, 'service_id', CAST(NULL AS STRING)),
      IF(case_id IS NULL, 'case_id', CAST(NULL AS STRING)),
      IF(team_id IS NULL, 'team_id', CAST(NULL AS STRING)),
      IF(branch_id IS NULL, 'branch_id', CAST(NULL AS STRING)),
      IF(manager_id IS NULL, 'manager_id', CAST(NULL AS STRING)),
      IF(representative_id IS NULL, 'representative_id', CAST(NULL AS STRING)),
      IF(customer_id IS NULL, 'customer_id', CAST(NULL AS STRING)),
      IF(event_type IS NULL, 'event_type', CAST(NULL AS STRING)),
      IF(event_version_s IS NULL, 'event_version', CAST(NULL AS STRING)),
      IF(occurred_at_s IS NULL, 'occurred_at', CAST(NULL AS STRING)),
      IF(ingested_at_s IS NULL, 'ingested_at', CAST(NULL AS STRING)),
      IF(service_type IS NULL, 'service_type', CAST(NULL AS STRING)),
      IF(priority IS NULL, 'priority', CAST(NULL AS STRING)),
      IF(channel IS NULL, 'channel', CAST(NULL AS STRING)),
      IF(status IS NULL, 'status', CAST(NULL AS STRING))))
    WHEN 'REPRESENTATIVE_OWNERSHIP_MISMATCH' THEN CONCAT('representative ', representative_id,
      ' does not report to manager ', manager_id, ' in branch ', branch_id)
    WHEN 'CUSTOMER_BRANCH_MISMATCH' THEN CONCAT('customer ', customer_id, ' is not in branch ', branch_id)
    WHEN 'MANAGER_BRANCH_MISMATCH' THEN CONCAT('manager ', manager_id, ' does not run branch ', branch_id)
    WHEN 'BRANCH_TEAM_MISMATCH' THEN CONCAT('branch ', branch_id, ' is not in team ', team_id)
    WHEN 'CASE_ATTRIBUTE_MISMATCH' THEN CONCAT(case_id, ' does not have service_type=', service_type,
      ' priority=', priority)
    ELSE reject_reason
  END AS reason_detail,
  event_id, service_id, team_id, kafka_key, kafka_partition, kafka_offset, kafka_timestamp, payload,
  CAST(proc_time AS TIMESTAMP_LTZ(3)) AS rejected_at
FROM checked_events
WHERE reject_reason IS NOT NULL
;
EXECUTE STATEMENT SET
BEGIN
INSERT INTO lake.bank_service.service_events
SELECT event_id, service_id, case_id, team_id, branch_id, manager_id, representative_id, customer_id,
  event_type, event_version, occurred_at, ingested_at, service_type, priority, channel, status,
  content_hash, kafka_partition, kafka_offset, kafka_timestamp
FROM deduped_events;

-- State by version, not by arrival. Arg-max/arg-min over a zero-padded
-- "version|time|event_id|fields" string picks the whole row of the highest
-- (state) or lowest (opening) version in one append-only GROUP BY.
INSERT INTO lake.bank_service.service_current
SELECT
  service_id,
  team_id,
  SPLIT_INDEX(opening, '|', 3), SPLIT_INDEX(opening, '|', 4), SPLIT_INDEX(opening, '|', 5),
  SPLIT_INDEX(opening, '|', 6), SPLIT_INDEX(opening, '|', 7), SPLIT_INDEX(opening, '|', 8),
  SPLIT_INDEX(opening, '|', 9), SPLIT_INDEX(opening, '|', 10),
  SPLIT_INDEX(opening, '|', 2),
  CAST(SPLIT_INDEX(opening, '|', 0) AS INT),
  CAST(SPLIT_INDEX(latest, '|', 0) AS INT),
  SPLIT_INDEX(latest, '|', 4),
  SPLIT_INDEX(latest, '|', 2),
  SPLIT_INDEX(latest, '|', 3),
  CAST(TO_TIMESTAMP(SPLIT_INDEX(latest, '|', 1), 'yyyy-MM-dd HH:mm:ss.SSS') AS TIMESTAMP_LTZ(3)),
  opened_at,
  first_response_at,
  SPLIT_INDEX(latest, '|', 4) = 'closed',
  -- The closure an evaluation must point to: the highest-version
  -- status_changed -> closed event, while the service is closed now. A later
  -- documentation_added (status stays closed) does not move it; a reopen
  -- clears it until a new close.
  IF(SPLIT_INDEX(latest, '|', 4) = 'closed', SPLIT_INDEX(closing, '|', 2), CAST(NULL AS STRING)),
  IF(SPLIT_INDEX(latest, '|', 4) = 'closed', CAST(SPLIT_INDEX(closing, '|', 0) AS INT), CAST(NULL AS INT)),
  IF(SPLIT_INDEX(latest, '|', 4) = 'closed',
     CAST(TO_TIMESTAMP(SPLIT_INDEX(closing, '|', 1), 'yyyy-MM-dd HH:mm:ss.SSS') AS TIMESTAMP_LTZ(3)),
     CAST(NULL AS TIMESTAMP_LTZ(3))),
  reopen_count,
  event_count,
  distinct_versions,
  ownership_variants,
  updated_at
FROM (
  SELECT
    service_id,
    MAX(team_id) AS team_id,
    MAX(CONCAT(LPAD(CAST(event_version AS STRING), 10, '0'), '|',
      DATE_FORMAT(occurred_ts, 'yyyy-MM-dd HH:mm:ss.SSS'), '|', event_id, '|', event_type, '|', status)) AS latest,
    MIN(CONCAT(LPAD(CAST(event_version AS STRING), 10, '0'), '|',
      DATE_FORMAT(occurred_ts, 'yyyy-MM-dd HH:mm:ss.SSS'), '|', event_id, '|', case_id, '|', branch_id, '|',
      manager_id, '|', representative_id, '|', customer_id, '|', service_type, '|', priority, '|', channel)) AS opening,
    MAX(IF(event_type = 'status_changed' AND status = 'closed',
      CONCAT(LPAD(CAST(event_version AS STRING), 10, '0'), '|', DATE_FORMAT(occurred_ts, 'yyyy-MM-dd HH:mm:ss.SSS'),
        '|', event_id), CAST(NULL AS STRING))) AS closing,
    MIN(IF(event_type = 'service_opened', occurred_at, CAST(NULL AS TIMESTAMP_LTZ(3)))) AS opened_at,
    MIN(IF(event_type = 'first_response', occurred_at, CAST(NULL AS TIMESTAMP_LTZ(3)))) AS first_response_at,
    CAST(SUM(IF(event_type = 'service_reopened', 1, 0)) AS INT) AS reopen_count,
    COUNT(*) AS event_count,
    COUNT(DISTINCT event_version) AS distinct_versions,
    COUNT(DISTINCT CONCAT_WS('/', case_id, branch_id, manager_id, representative_id, customer_id)) AS ownership_variants,
    MAX(kafka_timestamp) AS updated_at
  FROM deduped_events
  GROUP BY service_id
);

INSERT INTO lake.bank_service.service_events_rejected
SELECT * FROM rejected_events;

INSERT INTO kafka_service_rejected
SELECT kafka_key, 'bank.service.events', reason_code, reason_detail, event_id, team_id, kafka_partition, kafka_offset,
  payload, rejected_at
FROM rejected_events;

INSERT INTO lake.bank_service.event_id_quality
SELECT event_id, COUNT(*), COUNT(DISTINCT content_hash), MIN(kafka_timestamp), MAX(kafka_timestamp)
FROM valid_events
GROUP BY event_id
HAVING COUNT(*) > 1;
END
