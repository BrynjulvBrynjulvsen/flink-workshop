-- This job can be restarted or changed without invoking Ollama again.
SET 'pipeline.name' = 'workshop-demo-ai-validate';
-- SQL validates usable fields; it is not the Java operator's exact JSON-schema
-- check. JSON_VALUE may coerce scalar types and extra fields are retained in raw.
INSERT INTO enriched_comments
SELECT event_id, fixture_id, run_id, original_comment, emitted_at, attempt_id,
       `model`, model_digest, prompt_hash,
       CASE WHEN validation_error IS NULL THEN 'ok' ELSE 'error' END,
       inappropriate, relevant, category, sanitized_text, reason,
       CAST(NULL AS BIGINT), raw_response, validation_error, 'ml_predict', http_status_code
FROM checked_predictions;
