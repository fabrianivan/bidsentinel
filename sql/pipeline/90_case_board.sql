-- A readable case board (works even if the model wraps its JSON in markdown).
CREATE VIEW IF NOT EXISTS case_board AS
SELECT
  tender_id,
  REGEXP_EXTRACT(response, '"action"\s*:\s*"([A-Z_]+)"', 1)                       AS action,
  TRY_CAST(REGEXP_EXTRACT(response, '"risk_score"\s*:\s*([0-9.]+)', 1) AS DOUBLE) AS risk_score,
  REGEXP_EXTRACT(response, '"headline"\s*:\s*"([^"]*)"', 1)                       AS headline,
  flags,
  vendor_ids,
  status
FROM cases;
