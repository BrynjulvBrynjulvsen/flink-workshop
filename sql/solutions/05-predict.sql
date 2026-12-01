-- Raw model text is persisted before any JSON validation. The provider returns
-- assistant content, not the complete HTTP response. Provider failures fail the
-- job visibly; no automatic HTTP retry or job restart is configured.
INSERT INTO feedback_predictions
SELECT event_id, fixture_id, run_id, original_comment, emitted_at, UUID(),
       {{model}}, {{digest}}, {{prompt_hash}},
       raw_response, CAST(NULL AS STRING), CAST(NULL AS INT)
FROM ML_PREDICT(
  TABLE model_input,
  MODEL feedback_model,
  DESCRIPTOR(comment_json),
  MAP['async', 'true', 'max-concurrent-operations', '2', 'timeout', '70s']
);
