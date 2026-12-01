SET 'execution.target' = 'remote';
SET 'rest.address' = 'jobmanager';
SET 'rest.port' = '8081';
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.attached' = 'false';
SET 'parallelism.default' = '1';
SET 'execution.checkpointing.interval' = '5 s';

CREATE TABLE feedback_predictions (
  event_id STRING, fixture_id STRING, run_id STRING,
  original_comment STRING, emitted_at STRING, attempt_id STRING,
  `model` STRING, model_digest STRING, prompt_hash STRING,
  raw_response STRING, error STRING, http_status_code INT
) WITH (
  'connector' = 'kafka', 'topic' = 'feedback-predictions',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'feedback-validation', 'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE VIEW parsed_predictions AS
SELECT *,
  JSON_VALUE(raw_response, '$.relevant' RETURNING BOOLEAN NULL ON EMPTY NULL ON ERROR) AS relevant,
  JSON_VALUE(raw_response, '$.inappropriate' RETURNING BOOLEAN NULL ON EMPTY NULL ON ERROR) AS inappropriate,
  JSON_VALUE(raw_response, '$.category' NULL ON EMPTY NULL ON ERROR) AS category,
  JSON_VALUE(raw_response, '$.reason' NULL ON EMPTY NULL ON ERROR) AS reason,
  JSON_VALUE(raw_response, '$.sanitized_text' NULL ON EMPTY NULL ON ERROR) AS sanitized_text,
  -- A wildcard over a one-element array preserves JSON null as [null].
  -- Missing fields produce [], while objects/arrays remain [{}]/[[]].
  -- JSON_EXISTS alone treats an explicit JSON null as missing in Flink 2.3.
  JSON_QUERY(CONCAT('[', raw_response, ']'), '$[*].sanitized_text'
    NULL ON EMPTY NULL ON ERROR) AS sanitized_values
FROM feedback_predictions;

CREATE VIEW checked_predictions AS
SELECT *,
  CASE WHEN error IS NOT NULL THEN error
       WHEN raw_response IS NULL OR NOT (raw_response IS JSON OBJECT)
         OR relevant IS NULL OR inappropriate IS NULL OR reason IS NULL
         OR category IS NULL OR category NOT IN ('delivery','billing','product','support','other')
         OR (relevant AND (sanitized_text IS NULL OR CHAR_LENGTH(TRIM(sanitized_text)) = 0))
         OR (NOT relevant AND COALESCE(sanitized_values, '') <> '[null]')
       THEN 'Model output failed SQL validation'
       ELSE CAST(NULL AS STRING) END AS validation_error
FROM parsed_predictions;

CREATE TABLE enriched_comments (
  event_id STRING, fixture_id STRING, run_id STRING, original_comment STRING,
  emitted_at STRING, attempt_id STRING, `model` STRING, model_digest STRING,
  prompt_hash STRING, status STRING, inappropriate BOOLEAN, relevant BOOLEAN,
  category STRING, sanitized_text STRING, reason STRING, latency_ms BIGINT,
  raw_response STRING, error STRING, inference_mode STRING, http_status_code INT
) WITH (
  'connector' = 'kafka', 'topic' = 'enriched-comments',
  'properties.bootstrap.servers' = 'kafka:9092', 'format' = 'json'
);
