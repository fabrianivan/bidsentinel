-- =============================================================================
-- BidSentinel, step 2: the investigating Streaming Agent
--
-- Prerequisites:
--   * sql/01_rules.sql is running (risk_signals exists).
--   * mcp_server.py is running and reachable from the internet through a tunnel,
--     for example `ngrok http 8000` or `cloudflared tunnel --url http://localhost:8000`.
--   * A text-generation model registered in Flink. Reuse the one from the workshop
--     and replace `llm` below with its name, or create one with the template in A.
-- =============================================================================


-- A. Model (skip if you already have one from the workshop) ------------------------
-- CREATE CONNECTION bedrock_claude
-- WITH (
--   'type' = 'bedrock',
--   'endpoint' = 'https://bedrock-runtime.<region>.amazonaws.com/model/<claude-model-id>/invoke',
--   'aws-access-key' = '<aws-access-key>',
--   'aws-secret-key' = '<aws-secret-key>'
-- );
--
-- CREATE MODEL llm
-- INPUT (prompt STRING)
-- OUTPUT (response STRING)
-- WITH (
--   'provider' = 'bedrock',
--   'task' = 'text_generation',
--   'bedrock.connection' = 'bedrock_claude'
-- );


-- B. Tools: the BidSentinel MCP server --------------------------------------------
CREATE CONNECTION bidsentinel_mcp
WITH (
  'type' = 'mcp_server',
  'endpoint' = 'https://<your-tunnel-host>/mcp',
  'api-key' = '<MCP_API_KEY from your .env, or any placeholder if you left it empty>',
  'transport-type' = 'STREAMABLE_HTTP'
);

CREATE TOOL bidsentinel_tools
USING CONNECTION bidsentinel_mcp
WITH (
  'type' = 'mcp',
  'allowed_tools' = 'get_vendor_profile,find_related_vendors,get_bid_history,search_past_cases,send_alert',
  'request_timeout' = '30'
);


-- C. The agent ------------------------------------------------------------------
CREATE AGENT bid_investigator
USING MODEL llm
USING PROMPT 'You are BidSentinel, a public-procurement integrity investigator. You receive one risk signal about a tender that has just closed. Investigate before you judge:
1. Call get_vendor_profile for every vendor in the signal.
2. Call find_related_vendors for each vendor, to find shared directors, shared addresses, shared IP addresses and former directorships at blacklisted companies.
3. Call get_bid_history for the vendors that look connected, to look for bid rotation (the same firms bidding together and taking turns to win).
4. Call search_past_cases with the red flags, to find similar audit findings and how they ended.
Rules: cite only facts returned by the tools or stated in the signal. An abnormally low bid on its own is not evidence of fraud: unless other evidence exists, ask for a price breakdown (CLARIFY) or clear it (PROCEED).
Choose one action: PROCEED (no credible concern), CLARIFY (ask bidders for justification before the award), FREEZE_AWARD (strong evidence of collusion or an ineligible bidder).
If and only if the action is FREEZE_AWARD, call send_alert exactly once with the tender_id, action, risk_score and headline.
Reply with only one JSON object and no other text or markdown: {"tender_id": "...", "action": "PROCEED|CLARIFY|FREEZE_AWARD", "risk_score": 0.0, "headline": "one sentence", "evidence": ["..."], "tools_used": ["..."]}'
USING TOOLS bidsentinel_tools
WITH (
  'max_iterations' = '12'
);


-- D. Optional: a log table that records every model message and tool call --------
--    (good for the demo: show the agent's reasoning trail). Schema is fixed by Confluent.
CREATE TABLE agent_log (
  `agent_name` STRING NOT NULL,
  `job_id` STRING NOT NULL,
  `request_id` STRING NOT NULL,
  `statement_name` STRING NOT NULL,
  `iteration` INT NOT NULL,
  `type` STRING NOT NULL,
  `data` STRING NOT NULL,
  `metrics` STRING
)
WITH (
  'value.format' = 'avro-registry'
);


-- E. Run the agent on every risk signal -------------------------------------------
CREATE TABLE cases AS
SELECT signal_id, tender_id, flags, status, response
FROM risk_signals,
  LATERAL TABLE(AI_RUN_AGENT('bid_investigator', signal_summary, signal_id, 'agent_log'));
-- Without the log table, use: AI_RUN_AGENT('bid_investigator', signal_summary, signal_id)


-- F. A readable case board (works even if the model wraps the JSON in markdown) ----
CREATE VIEW case_board AS
SELECT
  tender_id,
  REGEXP_EXTRACT(response, '"action"\s*:\s*"([A-Z_]+)"', 1)                       AS action,
  TRY_CAST(REGEXP_EXTRACT(response, '"risk_score"\s*:\s*([0-9.]+)', 1) AS DOUBLE) AS risk_score,
  REGEXP_EXTRACT(response, '"headline"\s*:\s*"([^"]*)"', 1)                       AS headline,
  flags,
  status
FROM cases;

SELECT * FROM case_board;

-- The agent's tool calls for one tender:
-- SELECT `iteration`, `type`, `data` FROM agent_log WHERE request_id = '<tender_id>';
