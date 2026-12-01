-- Keep vendor_risk_state current: every agent finding and every auditor ruling, attributed
-- to each vendor that bid on the tender, aggregated per vendor. Counts are per DISTINCT tender,
-- so a tender investigated or ruled on twice is counted once; vendor_name is the latest seen.
INSERT INTO vendor_risk_state
SELECT
  vendor_id,
  LAST_VALUE(vendor_name),
  COUNT(DISTINCT CASE WHEN kind = 'FINDING' THEN tender_id END),
  COUNT(DISTINCT CASE WHEN kind = 'FINDING' AND action = 'FREEZE_AWARD' THEN tender_id END),
  COUNT(DISTINCT CASE WHEN kind = 'FINDING' AND action = 'CLARIFY' THEN tender_id END),
  MAX(risk_score),
  COUNT(DISTINCT CASE WHEN decision = 'CONFIRMED' THEN tender_id END),
  COUNT(DISTINCT CASE WHEN decision = 'DISMISSED' THEN tender_id END),
  MAX(CASE WHEN kind = 'FINDING' THEN tender_id END),
  CASE
    WHEN COUNT(DISTINCT CASE WHEN decision = 'CONFIRMED' THEN tender_id END) > 0 THEN 'CONFIRMED_RISK'
    WHEN COUNT(DISTINCT CASE WHEN kind = 'FINDING' AND action = 'FREEZE_AWARD' THEN tender_id END) > 0 THEN 'SUSPECTED'
    WHEN COUNT(DISTINCT CASE WHEN decision = 'DISMISSED' THEN tender_id END) > 0 THEN 'CLEARED_BY_AUDITOR'
    ELSE 'UNDER_REVIEW'
  END
FROM (
  SELECT
    b.vendor_id,
    b.vendor_name,
    c.tender_id,
    'FINDING' AS kind,
    REGEXP_EXTRACT(c.response, '"action"\s*:\s*"([A-Z_]+)"', 1) AS action,
    TRY_CAST(REGEXP_EXTRACT(c.response, '"risk_score"\s*:\s*([0-9.]+)', 1) AS DOUBLE) AS risk_score,
    CAST(NULL AS STRING) AS decision
  FROM cases /*+ OPTIONS('kafka.consumer.isolation-level' = 'read-uncommitted') */ c
  JOIN `bids` b ON c.tender_id = b.tender_id
  UNION ALL
  SELECT
    b.vendor_id,
    b.vendor_name,
    d.tender_id,
    'RULING' AS kind,
    CAST(NULL AS STRING) AS action,
    CAST(NULL AS DOUBLE) AS risk_score,
    d.decision
  FROM `auditor_decisions` d
  JOIN `bids` b ON d.tender_id = b.tender_id
)
GROUP BY vendor_id;
