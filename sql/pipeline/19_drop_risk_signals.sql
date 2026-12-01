-- CTAS cannot replace an existing table. Terraform re-runs this file (and 20) whenever the
-- rules change, so the derived risk_signals table is rebuilt from tender_round_stats.
DROP TABLE IF EXISTS risk_signals;
