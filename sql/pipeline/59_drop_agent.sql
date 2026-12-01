-- CREATE AGENT IF NOT EXISTS never updates an existing agent. Terraform re-runs this file
-- (and 60) whenever the agent's prompt or tools change, so changes actually take effect.
DROP AGENT IF EXISTS bid_investigator;
