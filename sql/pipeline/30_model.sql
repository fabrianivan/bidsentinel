-- Managed Model Inference: Confluent runs the model on the compute pool's cloud,
-- so no LLM keys are needed. `SHOW MODELS;` lists what your region offers.
CREATE MODEL IF NOT EXISTS bidsentinel_llm
INPUT (prompt STRING)
OUTPUT (response STRING)
WITH (
  'provider' = 'confluent',
  'task' = 'text_generation',
  'confluent.model' = '${llm_model}'
);
