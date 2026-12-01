SET 'pipeline.name' = 'workshop-feedback-sql';
INSERT INTO feedback_decisions
SELECT event_id, prompt_hash, model_digest, fixture_id, run_id, attempt_id,
  CASE WHEN status <> 'ok' THEN 'error'
       WHEN relevant THEN 'feedback' ELSE 'irrelevant' END,
  inappropriate, category,
  CASE WHEN status <> 'ok' OR NOT relevant THEN CAST(NULL AS STRING)
       WHEN inappropriate THEN sanitized_text
       ELSE original_comment END
FROM enriched_comments
-- Repeated inference attempts share the sink key. Keep the latest arrival.
-- Flink 2.3 requires this policy explicitly; this uses keyed materialization state.
ON CONFLICT DO DEDUPLICATE;
