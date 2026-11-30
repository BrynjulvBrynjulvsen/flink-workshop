SET 'pipeline.name' = 'workshop-feedback-exercise';
-- First load sql/04-feedback-tables.sql in the SQL client.
-- Implement INSERT INTO feedback_decisions SELECT ... FROM enriched_comments.
-- Route transport/validation errors to 'error', useful feedback to 'feedback',
-- and other successful results to 'irrelevant'.
-- Keep inappropriate=true on useful rewritten feedback; do not filter it away.
-- Preserve original_comment when appropriate; use sanitized_text when inappropriate.
-- Error and irrelevant outcomes have NULL feedback_text.
-- Preserve event_id, prompt_hash, model_digest, fixture_id, run_id and attempt_id.
-- Inspect sql/solutions/04-feedback.sql after making your prediction.
