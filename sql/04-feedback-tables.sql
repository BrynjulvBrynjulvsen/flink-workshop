SET 'execution.target' = 'remote';
SET 'rest.address' = 'jobmanager';
SET 'rest.port' = '8081';
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.attached' = 'false';
SET 'parallelism.default' = '1';
SET 'execution.checkpointing.interval' = '5 s';

CREATE TABLE enriched_comments (
  event_id STRING, fixture_id STRING, run_id STRING, original_comment STRING,
  attempt_id STRING, `model` STRING, model_digest STRING, prompt_hash STRING,
  status STRING, inappropriate BOOLEAN, relevant BOOLEAN, category STRING,
  sanitized_text STRING, reason STRING, latency_ms BIGINT, error STRING
) WITH (
  'connector' = 'kafka', 'topic' = 'enriched-comments',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'feedback-sql', 'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE TABLE feedback_decisions (
  event_id STRING, prompt_hash STRING, model_digest STRING,
  fixture_id STRING, run_id STRING, attempt_id STRING,
  route STRING, inappropriate BOOLEAN, category STRING, feedback_text STRING,
  PRIMARY KEY (event_id, prompt_hash, model_digest) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka', 'topic' = 'feedback-decisions',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json', 'value.format' = 'json'
);
