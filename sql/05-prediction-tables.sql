SET 'execution.target' = 'remote';
SET 'rest.address' = 'jobmanager';
SET 'rest.port' = '8081';
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.attached' = 'false';
SET 'parallelism.default' = '1';
SET 'execution.checkpointing.interval' = '5 s';
-- A provider/timeout failure stays FAILED until explicitly resubmitted, avoiding
-- automatic repeated model calls during an outage. Worker recovery is manual here.
SET 'restart-strategy.type' = 'none';

CREATE TABLE customer_comments (
  event_id STRING, fixture_id STRING, run_id STRING,
  original_comment STRING, emitted_at STRING
) WITH (
  'connector' = 'kafka', 'topic' = 'customer-comments',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'feedback-ml', 'scan.startup.mode' = 'earliest-offset',
  'format' = 'json'
);

CREATE VIEW model_input AS
SELECT *, JSON_OBJECT('comment' VALUE original_comment) AS comment_json
FROM customer_comments;

CREATE TABLE feedback_predictions (
  event_id STRING, fixture_id STRING, run_id STRING,
  original_comment STRING, emitted_at STRING, attempt_id STRING,
  `model` STRING, model_digest STRING, prompt_hash STRING,
  raw_response STRING, error STRING, http_status_code INT
) WITH (
  'connector' = 'kafka', 'topic' = 'feedback-predictions',
  'properties.bootstrap.servers' = 'kafka:9092', 'format' = 'json'
);
