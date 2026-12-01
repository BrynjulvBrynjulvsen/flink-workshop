-- Filled by the fixed workshop controller from the checked-in Modelfile and
-- installed model identity. Values are SQL-escaped, never browser-provided SQL.
CREATE TEMPORARY MODEL feedback_model
INPUT (comment_json STRING)
OUTPUT (raw_response STRING)
WITH (
  'provider' = 'openai',
  'endpoint' = {{endpoint}},
  'api-key' = 'ollama',
  'model' = {{model}},
  'system-prompt' = {{system_prompt}},
  'temperature' = '0', 'max-tokens' = '256',
  'response-format' = 'json_object',
  'error-handling-strategy' = 'FAILOVER'
);
