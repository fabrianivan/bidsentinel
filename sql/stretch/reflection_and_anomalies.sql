-- =============================================================================
-- BidSentinel, stretch goals. Only start these once 01 and 02 work end to end.
-- =============================================================================


-- S1. Reflection: a critic checks every finding before a human sees it ------------
-- Wrongly accusing a vendor is expensive, so the critic rejects claims that the
-- tools do not support. Tools sit on the sub-agents, and the drafter may run
-- several times, so the drafter gets lookup tools only and alerts move to S1c.

CREATE TOOL bidsentinel_lookup_tools
USING CONNECTION `bidsentinel-mcp`
WITH (
  'type' = 'mcp',
  'allowed_tools' = 'get_vendor_profile,find_related_vendors,get_bid_history,search_past_cases',
  'request_timeout' = '30'
);

CREATE AGENT bid_investigator_draft
USING MODEL bidsentinel_llm
USING PROMPT 'You are BidSentinel, a public-procurement integrity investigator. You receive one risk signal about a tender that has just closed. Use get_vendor_profile, find_related_vendors, get_bid_history and search_past_cases to investigate every vendor in the signal. Cite only facts returned by the tools or stated in the signal. An abnormally low bid on its own is not evidence of fraud. Choose PROCEED, CLARIFY or FREEZE_AWARD. Reply with only one JSON object: {"tender_id": "...", "action": "...", "risk_score": 0.0, "headline": "one sentence", "evidence": ["..."], "tools_used": ["..."]}'
USING TOOLS bidsentinel_lookup_tools
WITH ('max_iterations' = '12');

CREATE AGENT evidence_critic
USING MODEL bidsentinel_llm
USING PROMPT 'You review a procurement integrity finding before it reaches a human auditor. Wrongly accusing a vendor is costly. Check that: every evidence item is a concrete, verifiable fact (vendor IDs, percentages, dates, case IDs) that you can confirm with the tools; FREEZE_AWARD is used only with at least two independent indicators of collusion or a bidder linked to a blacklisted company; an abnormally low bid alone leads to CLARIFY or PROCEED; the risk_score matches the action.'
USING TOOLS bidsentinel_lookup_tools
WITH ('max_iterations' = '8');

CREATE AGENT bid_investigator_reviewed
USING AGENTS bid_investigator_draft, evidence_critic
WITH (
  'type' = 'reflection',
  'pass_condition' = 'approval',
  'max_iterations' = '3'
);

-- S1b. Reviewed cases
CREATE TABLE cases_reviewed AS
SELECT signal_id, tender_id, flags, status, response
FROM risk_signals,
  LATERAL TABLE(AI_RUN_AGENT('bid_investigator_reviewed', signal_summary, signal_id, 'agent_log'));

-- S1c. Alert only on approved FREEZE_AWARD findings
CREATE TOOL bidsentinel_alert_tool
USING CONNECTION `bidsentinel-mcp`
WITH ('type' = 'mcp', 'allowed_tools' = 'send_alert', 'request_timeout' = '30');

CREATE AGENT alerter
USING MODEL bidsentinel_llm
USING PROMPT 'You receive a JSON finding about a tender. Call send_alert exactly once with its tender_id, action, risk_score and headline. Then reply with the single word SENT.'
USING TOOLS bidsentinel_alert_tool
WITH ('max_iterations' = '3');

CREATE TABLE alerts_sent AS
SELECT tender_id, status, response
FROM (
  SELECT tender_id, response AS finding
  FROM cases_reviewed
  WHERE REGEXP_EXTRACT(response, '"action"\s*:\s*"([A-Z_]+)"', 1) = 'FREEZE_AWARD'
),
  LATERAL TABLE(AI_RUN_AGENT('alerter', finding, tender_id));


-- S2. Learned price outliers per category with built-in anomaly detection ----------
-- Complements the fixed ABNORMALLY_LOW_BID rule. Needs about 30 bids per category
-- to warm up (roughly 10-15 minutes of normal traffic).
CREATE TABLE bid_price_anomalies AS
SELECT
  tender_id,
  vendor_id,
  category,
  bid_pct,
  anomaly.forecast_value AS typical_pct,
  anomaly.lower_bound    AS lower_bound_pct,
  anomaly.upper_bound    AS upper_bound_pct
FROM (
  SELECT
    tender_id,
    vendor_id,
    category,
    100 * amount / owner_estimate AS bid_pct,
    ML_DETECT_ANOMALIES_ROBUST(
      100 * amount / owner_estimate,
      $rowtime,
      JSON_OBJECT('window' VALUE 30, 'threshold' VALUE 3.0)
    ) OVER (
      PARTITION BY category
      ORDER BY $rowtime
      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS anomaly
  FROM `bids`
)
WHERE anomaly.is_anomaly = TRUE;
