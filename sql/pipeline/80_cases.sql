-- Run the agent on every new risk signal. Starts from the latest offset so that a
-- replaced job never re-investigates (and re-alerts on) old signals.
-- read-uncommitted: no ~1 min wait for the upstream commit on this hop (at-least-once).
INSERT INTO cases
SELECT signal_id, tender_id, flags, vendor_ids, status, response
FROM risk_signals /*+ OPTIONS('scan.startup.mode' = 'latest-offset', 'kafka.consumer.isolation-level' = 'read-uncommitted') */,
  LATERAL TABLE(AI_RUN_AGENT('bid_investigator', signal_summary, signal_id, 'agent_log'));
