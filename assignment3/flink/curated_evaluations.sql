-- Stage 4a: evaluation stream. Reads bank.service.evaluations (submitted /
-- approved / revoked), validates structure and the evaluator's authority, and
-- keeps FACTS only - no score is computed here. Q/C/S/D and the service score
-- are computed in one place, the Cube model (stage 4b), so Superset, the chat
-- and the league cannot drift apart.
--
--   evaluation_history          upsert  every valid message, first copy per message_id
--   evaluation_versions         upsert  one row per (evaluation_id, version): levels + rating
--   evaluation_current          upsert  one row per service: the active approved version
--   evaluations_rejected        upsert  rejected messages + reason (PK partition, offset)
--   kafka bank.service.rejected         the same rejects (shared feed, source_topic set)
--   evaluation_message_quality  upsert  message_ids seen more than once
--
-- Approval rules (section 7), implemented in evaluation_current:
--   * the active evaluation is the HIGHEST approved version of the service;
--   * a new draft (submitted) never changes it;
--   * approving a higher version supersedes the previous one;
--   * revoking the active version leaves the service WITHOUT an active
--     evaluation - no automatic return to an older version. A revoked version
--     cannot be approved again; a new (higher) version must be approved.
-- Checks that need the service itself (it is closed, the evaluation points at
-- the current closure, the case matches) are made in Cube, where both tables
-- meet; Flink has no join here, so nothing is retracted from the Kafka sink.
--
-- ${...} placeholders are filled by league/curated.py from data/hierarchy.json.
-- Statements are separated by a line containing only ";".

CREATE TEMPORARY TABLE kafka_service_evaluations (
  kafka_key        STRING,
  payload          STRING,
  kafka_partition  INT              METADATA FROM 'partition' VIRTUAL,
  kafka_offset     BIGINT           METADATA FROM 'offset'    VIRTUAL,
  kafka_timestamp  TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,
  proc_time AS PROCTIME()
) WITH (
  'connector' = 'kafka',
  'topic' = 'bank.service.evaluations',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'a3-curated-evaluations',
  -- Same restart policy as the events job: without state, replay everything
  -- into keyed upsert tables.
  'scan.startup.mode' = 'earliest-offset',
  'key.format' = 'raw',
  'key.fields' = 'kafka_key',
  'value.format' = 'raw',
  'value.fields-include' = 'EXCEPT_KEY'
)
;
CREATE TEMPORARY TABLE kafka_evaluation_rejected (
  kafka_key        STRING,
  source_topic     STRING,
  reason_code      STRING,
  reason_detail    STRING,
  record_id        STRING,
  team_id          STRING,
  source_partition INT,
  source_offset    BIGINT,
  payload          STRING,
  rejected_at      TIMESTAMP_LTZ(3)
) WITH (
  'connector' = 'kafka',
  'topic' = 'bank.service.rejected',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'raw',
  'key.fields' = 'kafka_key',
  'value.format' = 'json',
  'value.json.timestamp-format.standard' = 'ISO-8601',
  'value.fields-include' = 'ALL',
  'sink.delivery-guarantee' = 'at-least-once'
)
;
CREATE TABLE IF NOT EXISTS lake.bank_service.evaluation_history (
  message_id                  STRING,
  action                      STRING,
  evaluation_id               STRING,
  evaluation_version          INT,
  team_id                     STRING,
  case_id                     STRING,
  service_id                  STRING,
  evaluated_service_version   INT,
  evaluated_closure_event_id  STRING,
  actor_id                    STRING,
  actor_role                  STRING,
  data_origin                 STRING,
  occurred_at                 TIMESTAMP_LTZ(3),
  rationale                   STRING,
  q_request_identification    STRING,
  q_solution_correctness      STRING,
  q_handling_completeness     STRING,
  q_explanation_clarity       STRING,
  d_request_description       STRING,
  d_actions_taken             STRING,
  d_handling_outcome          STRING,
  d_follow_up_or_closure      STRING,
  customer_rating             INT,
  rating_source               STRING,
  content_hash                STRING,
  kafka_partition             INT,
  kafka_offset                BIGINT,
  kafka_timestamp             TIMESTAMP_LTZ(3),
  PRIMARY KEY (message_id) NOT ENFORCED
) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true',
  'write.format.default' = 'parquet'
)
;
CREATE TABLE IF NOT EXISTS lake.bank_service.evaluation_versions (
  evaluation_id               STRING,
  evaluation_version          INT,
  team_id                     STRING,
  case_id                     STRING,
  service_id                  STRING,
  evaluated_service_version   INT,
  evaluated_closure_event_id  STRING,
  submitted_message_id        STRING,
  submitted_by                STRING,
  submitted_at                TIMESTAMP_LTZ(3),
  data_origin                 STRING,
  rationale                   STRING,
  q_request_identification    STRING,
  q_solution_correctness      STRING,
  q_handling_completeness     STRING,
  q_explanation_clarity       STRING,
  d_request_description       STRING,
  d_actions_taken             STRING,
  d_handling_outcome          STRING,
  d_follow_up_or_closure      STRING,
  customer_rating             INT,
  rating_source               STRING,
  PRIMARY KEY (evaluation_id, evaluation_version) NOT ENFORCED
) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true',
  'write.format.default' = 'parquet'
)
;
CREATE TABLE IF NOT EXISTS lake.bank_service.evaluation_current (
  service_id                  STRING,
  team_id                     STRING,
  case_id                     STRING,
  evaluation_id               STRING,
  evaluation_version          INT,
  approval_state              STRING,
  is_active                   BOOLEAN,
  approved_at                 TIMESTAMP_LTZ(3),
  approved_by                 STRING,
  approver_role               STRING,
  approved_service_version    INT,
  approved_closure_event_id   STRING,
  revoked_at                  TIMESTAMP_LTZ(3),
  revoked_by                  STRING,
  approved_versions           BIGINT,
  PRIMARY KEY (service_id) NOT ENFORCED
) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true',
  'write.format.default' = 'parquet'
)
;
CREATE TABLE IF NOT EXISTS lake.bank_service.evaluations_rejected (
  reason_code       STRING,
  reason_detail     STRING,
  message_id        STRING,
  evaluation_id     STRING,
  service_id        STRING,
  team_id           STRING,
  actor_id          STRING,
  kafka_key         STRING,
  kafka_partition   INT,
  kafka_offset      BIGINT,
  kafka_timestamp   TIMESTAMP_LTZ(3),
  payload           STRING,
  rejected_at       TIMESTAMP_LTZ(3),
  PRIMARY KEY (kafka_partition, kafka_offset) NOT ENFORCED
) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true',
  'write.format.default' = 'parquet'
)
;
CREATE TABLE IF NOT EXISTS lake.bank_service.evaluation_message_quality (
  message_id         STRING,
  copies             BIGINT,
  distinct_contents  BIGINT,
  first_seen_at      TIMESTAMP_LTZ(3),
  last_seen_at       TIMESTAMP_LTZ(3),
  PRIMARY KEY (message_id) NOT ENFORCED
) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true',
  'write.format.default' = 'parquet'
)
;
CREATE TEMPORARY VIEW parsed_evaluations AS
SELECT
  kafka_key, payload, kafka_partition, kafka_offset, kafka_timestamp, proc_time,
  payload IS JSON OBJECT AS is_json,
  JSON_VALUE(payload, '$.schema_version')             AS schema_version,
  JSON_VALUE(payload, '$.message_id')                 AS message_id,
  JSON_VALUE(payload, '$.action')                     AS action,
  JSON_VALUE(payload, '$.evaluation_id')              AS evaluation_id,
  JSON_VALUE(payload, '$.evaluation_version')         AS evaluation_version_s,
  JSON_VALUE(payload, '$.team_id')                    AS team_id,
  JSON_VALUE(payload, '$.case_id')                    AS case_id,
  JSON_VALUE(payload, '$.service_id')                 AS service_id,
  JSON_VALUE(payload, '$.evaluated_service_version')  AS evaluated_service_version_s,
  JSON_VALUE(payload, '$.evaluated_closure_event_id') AS evaluated_closure_event_id,
  JSON_VALUE(payload, '$.actor_id')                   AS actor_id,
  JSON_VALUE(payload, '$.actor_role')                 AS actor_role,
  JSON_VALUE(payload, '$.data_origin')                AS data_origin,
  JSON_VALUE(payload, '$.occurred_at')                AS occurred_at_s,
  JSON_VALUE(payload, '$.rationale')                  AS rationale,
  JSON_VALUE(payload, '$.q_levels.request_identification') AS q_request_identification,
  JSON_VALUE(payload, '$.q_levels.solution_correctness')   AS q_solution_correctness,
  JSON_VALUE(payload, '$.q_levels.handling_completeness')  AS q_handling_completeness,
  JSON_VALUE(payload, '$.q_levels.explanation_clarity')    AS q_explanation_clarity,
  JSON_VALUE(payload, '$.d_levels.request_description')    AS d_request_description,
  JSON_VALUE(payload, '$.d_levels.actions_taken')          AS d_actions_taken,
  JSON_VALUE(payload, '$.d_levels.handling_outcome')       AS d_handling_outcome,
  JSON_VALUE(payload, '$.d_levels.follow_up_or_closure')   AS d_follow_up_or_closure,
  JSON_VALUE(payload, '$.customer_rating')            AS customer_rating_s,
  JSON_VALUE(payload, '$.rating_source')              AS rating_source,
  TRY_CAST(REPLACE(REPLACE(JSON_VALUE(payload, '$.occurred_at'), 'T', ' '), 'Z', '') AS TIMESTAMP(3)) AS occurred_ts
FROM kafka_service_evaluations
;
CREATE TEMPORARY VIEW checked_evaluations AS
SELECT *,
  CASE
    WHEN payload IS NULL OR NOT is_json THEN 'INVALID_JSON'
    WHEN schema_version IS NULL OR message_id IS NULL OR action IS NULL OR evaluation_id IS NULL
      OR evaluation_version_s IS NULL OR team_id IS NULL OR case_id IS NULL OR service_id IS NULL
      OR evaluated_service_version_s IS NULL OR evaluated_closure_event_id IS NULL OR actor_id IS NULL
      OR actor_role IS NULL OR data_origin IS NULL OR occurred_at_s IS NULL THEN 'MISSING_FIELD'
    WHEN schema_version <> '1' THEN 'UNSUPPORTED_SCHEMA_VERSION'
    WHEN NOT (REGEXP(message_id, '^T[0-9]{2}-EV[0-9]{4,}$') AND REGEXP(evaluation_id, '^T[0-9]{2}-V[0-9]{4,}$')
      AND REGEXP(team_id, '^T[0-9]{2}$') AND REGEXP(case_id, '^CASE-[0-9]{2}$')
      AND REGEXP(service_id, '^T[0-9]{2}-S[0-9]{4,}$')
      AND REGEXP(evaluated_closure_event_id, '^T[0-9]{2}-E[0-9]{4,}$')) THEN 'INVALID_ID'
    WHEN SUBSTRING(message_id FROM 1 FOR 3) <> team_id OR SUBSTRING(evaluation_id FROM 1 FOR 3) <> team_id
      OR SUBSTRING(service_id FROM 1 FOR 3) <> team_id
      OR SUBSTRING(evaluated_closure_event_id FROM 1 FOR 3) <> team_id THEN 'ID_TEAM_MISMATCH'
    WHEN action NOT IN ('submitted', 'approved', 'revoked') THEN 'INVALID_ACTION'
    WHEN NOT REGEXP(evaluation_version_s, '^[1-9][0-9]{0,8}$')
      OR NOT REGEXP(evaluated_service_version_s, '^[1-9][0-9]{0,8}$') THEN 'INVALID_VERSION'
    WHEN NOT REGEXP(occurred_at_s, '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?Z$')
      OR occurred_ts IS NULL THEN 'INVALID_TIMESTAMP'
    WHEN actor_role NOT IN ('evaluator', 'competition_admin') THEN 'INVALID_ROLE'
    WHEN data_origin NOT IN ('demo', 'official') THEN 'INVALID_DATA_ORIGIN'
    WHEN POSITION(CONCAT('|', case_id, '|') IN '${CASE_KEYS}') = 0 THEN 'UNKNOWN_CASE'
    WHEN POSITION(CONCAT('|', team_id, '|') IN '${TEAM_KEYS}') = 0 THEN 'UNKNOWN_TEAM'
    WHEN POSITION(CONCAT('|', actor_id, '|') IN '${REP_IDS}') > 0 THEN 'REPRESENTATIVE_CANNOT_EVALUATE'
    WHEN POSITION(CONCAT('|', team_id, '/', actor_id, '/', actor_role, '|') IN '${EVALUATOR_KEYS}') = 0
      THEN 'UNAUTHORIZED_ACTOR'
    WHEN data_origin = 'official' AND POSITION(CONCAT('|', team_id, '/', actor_id, '|') IN '${OFFICIAL_KEYS}') = 0
      THEN 'OFFICIAL_NOT_AUTHORIZED'
    WHEN action = 'submitted' AND (q_request_identification IS NULL OR q_solution_correctness IS NULL
      OR q_handling_completeness IS NULL OR q_explanation_clarity IS NULL OR d_request_description IS NULL
      OR d_actions_taken IS NULL OR d_handling_outcome IS NULL OR d_follow_up_or_closure IS NULL
      OR customer_rating_s IS NULL OR rating_source IS NULL) THEN 'MISSING_LEVELS'
    WHEN action = 'submitted' AND (
      q_request_identification NOT IN ('missing', 'partial', 'complete')
      OR q_solution_correctness NOT IN ('missing', 'partial', 'complete')
      OR q_handling_completeness NOT IN ('missing', 'partial', 'complete')
      OR q_explanation_clarity NOT IN ('missing', 'partial', 'complete')
      OR d_request_description NOT IN ('missing', 'partial', 'complete')
      OR d_actions_taken NOT IN ('missing', 'partial', 'complete')
      OR d_handling_outcome NOT IN ('missing', 'partial', 'complete')
      OR d_follow_up_or_closure NOT IN ('missing', 'partial', 'complete')) THEN 'INVALID_LEVEL'
    WHEN action = 'submitted' AND (customer_rating_s NOT IN ('1', '2', '3', '4', '5')
      OR rating_source NOT IN ('simulated_customer', 'examiner')) THEN 'INVALID_RATING'
    ELSE CAST(NULL AS STRING)
  END AS reject_reason
FROM parsed_evaluations
;
CREATE TEMPORARY VIEW valid_evaluations AS
SELECT
  message_id, action, evaluation_id, CAST(evaluation_version_s AS INT) AS evaluation_version,
  team_id, case_id, service_id, CAST(evaluated_service_version_s AS INT) AS evaluated_service_version,
  evaluated_closure_event_id, actor_id, actor_role, data_origin,
  CAST(occurred_ts AS TIMESTAMP_LTZ(3)) AS occurred_at, occurred_ts, rationale,
  q_request_identification, q_solution_correctness, q_handling_completeness, q_explanation_clarity,
  d_request_description, d_actions_taken, d_handling_outcome, d_follow_up_or_closure,
  CAST(customer_rating_s AS INT) AS customer_rating, rating_source,
  MD5(CONCAT_WS('|', message_id, action, evaluation_id, evaluation_version_s, team_id, case_id, service_id,
    evaluated_service_version_s, evaluated_closure_event_id, actor_id, actor_role, data_origin,
    DATE_FORMAT(occurred_ts, 'yyyy-MM-dd HH:mm:ss.SSS'), rationale,
    q_request_identification, q_solution_correctness, q_handling_completeness, q_explanation_clarity,
    d_request_description, d_actions_taken, d_handling_outcome, d_follow_up_or_closure,
    customer_rating_s, rating_source)) AS content_hash,
  kafka_partition, kafka_offset, kafka_timestamp, proc_time
FROM checked_evaluations
WHERE reject_reason IS NULL
;
CREATE TEMPORARY VIEW deduped_evaluations AS
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY message_id ORDER BY proc_time ASC) AS rn
  FROM valid_evaluations
) WHERE rn = 1
;
-- First submission of each (evaluation_id, version) wins: the content of a
-- version is never changed afterwards (a correction is a new version).
CREATE TEMPORARY VIEW first_submissions AS
SELECT * FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY evaluation_id, evaluation_version ORDER BY proc_time ASC) AS rn
  FROM valid_evaluations
  WHERE action = 'submitted'
) WHERE rn = 1
;
-- One row per approved/revoked version; flags only grow, so duplicates of an
-- approve or revoke message change nothing.
CREATE TEMPORARY VIEW decisions_per_version AS
SELECT
  service_id, evaluation_id, evaluation_version,
  MAX(team_id) AS team_id,
  MAX(case_id) AS case_id,
  SUM(IF(action = 'approved', 1, 0)) AS approvals,
  SUM(IF(action = 'revoked', 1, 0)) AS revocations,
  MIN(IF(action = 'approved', CONCAT(DATE_FORMAT(occurred_ts, 'yyyy-MM-dd HH:mm:ss.SSS'), '|', actor_id, '|',
    actor_role, '|', CAST(evaluated_service_version AS STRING), '|', evaluated_closure_event_id),
    CAST(NULL AS STRING))) AS first_approval,
  MIN(IF(action = 'revoked', CONCAT(DATE_FORMAT(occurred_ts, 'yyyy-MM-dd HH:mm:ss.SSS'), '|', actor_id),
    CAST(NULL AS STRING))) AS first_revocation
FROM valid_evaluations
WHERE action IN ('approved', 'revoked')
GROUP BY service_id, evaluation_id, evaluation_version
;
CREATE TEMPORARY VIEW rejected_evaluations AS
SELECT
  reject_reason AS reason_code,
  CASE reject_reason
    WHEN 'REPRESENTATIVE_CANNOT_EVALUATE' THEN CONCAT(actor_id, ' is a representative and may not evaluate or approve')
    WHEN 'UNAUTHORIZED_ACTOR' THEN CONCAT(actor_id, ' (', actor_role, ') is not an authorised evaluator for ', team_id)
    WHEN 'OFFICIAL_NOT_AUTHORIZED' THEN CONCAT(actor_id, ' may not send official evaluations (demo only)')
    WHEN 'MISSING_LEVELS' THEN 'a submission needs all 4 Q levels, all 4 D levels, customer_rating and rating_source'
    ELSE reject_reason
  END AS reason_detail,
  message_id, evaluation_id, service_id, team_id, actor_id, kafka_key, kafka_partition, kafka_offset,
  kafka_timestamp, payload, CAST(proc_time AS TIMESTAMP_LTZ(3)) AS rejected_at
FROM checked_evaluations
WHERE reject_reason IS NOT NULL
;
EXECUTE STATEMENT SET
BEGIN
INSERT INTO lake.bank_service.evaluation_history
SELECT message_id, action, evaluation_id, evaluation_version, team_id, case_id, service_id,
  evaluated_service_version, evaluated_closure_event_id, actor_id, actor_role, data_origin, occurred_at,
  rationale, q_request_identification, q_solution_correctness, q_handling_completeness, q_explanation_clarity,
  d_request_description, d_actions_taken, d_handling_outcome, d_follow_up_or_closure, customer_rating,
  rating_source, content_hash, kafka_partition, kafka_offset, kafka_timestamp
FROM deduped_evaluations;

INSERT INTO lake.bank_service.evaluation_versions
SELECT evaluation_id, evaluation_version, team_id, case_id, service_id, evaluated_service_version,
  evaluated_closure_event_id, message_id, actor_id, occurred_at, data_origin, rationale,
  q_request_identification, q_solution_correctness, q_handling_completeness, q_explanation_clarity,
  d_request_description, d_actions_taken, d_handling_outcome, d_follow_up_or_closure, customer_rating,
  rating_source
FROM first_submissions;

-- top = the highest approved version: "version|revoked?|evaluation_id|approval fields|revocation fields"
INSERT INTO lake.bank_service.evaluation_current
SELECT
  service_id, team_id, case_id,
  SPLIT_INDEX(top, '|', 2),
  CAST(SPLIT_INDEX(top, '|', 0) AS INT),
  IF(SPLIT_INDEX(top, '|', 1) = '1', 'revoked', 'approved'),
  SPLIT_INDEX(top, '|', 1) = '0',
  CAST(TO_TIMESTAMP(SPLIT_INDEX(top, '|', 3), 'yyyy-MM-dd HH:mm:ss.SSS') AS TIMESTAMP_LTZ(3)),
  SPLIT_INDEX(top, '|', 4),
  SPLIT_INDEX(top, '|', 5),
  CAST(SPLIT_INDEX(top, '|', 6) AS INT),
  SPLIT_INDEX(top, '|', 7),
  IF(SPLIT_INDEX(top, '|', 8) = '-', CAST(NULL AS TIMESTAMP_LTZ(3)),
     CAST(TO_TIMESTAMP(SPLIT_INDEX(top, '|', 8), 'yyyy-MM-dd HH:mm:ss.SSS') AS TIMESTAMP_LTZ(3))),
  IF(SPLIT_INDEX(top, '|', 9) = '-', CAST(NULL AS STRING), SPLIT_INDEX(top, '|', 9)),
  approved_versions
FROM (
  SELECT
    service_id,
    MAX(team_id) AS team_id,
    MAX(case_id) AS case_id,
    MAX(CONCAT(LPAD(CAST(evaluation_version AS STRING), 10, '0'), '|', IF(revocations > 0, '1', '0'), '|',
      evaluation_id, '|', first_approval, '|', COALESCE(first_revocation, '-|-'))) AS top,
    COUNT(*) AS approved_versions
  FROM decisions_per_version
  WHERE approvals > 0
  GROUP BY service_id
);

INSERT INTO lake.bank_service.evaluations_rejected
SELECT * FROM rejected_evaluations;

INSERT INTO kafka_evaluation_rejected
SELECT kafka_key, 'bank.service.evaluations', reason_code, reason_detail, message_id, team_id,
  kafka_partition, kafka_offset, payload, rejected_at
FROM rejected_evaluations;

INSERT INTO lake.bank_service.evaluation_message_quality
SELECT message_id, COUNT(*), COUNT(DISTINCT content_hash), MIN(kafka_timestamp), MAX(kafka_timestamp)
FROM valid_evaluations
GROUP BY message_id
HAVING COUNT(*) > 1;
END
