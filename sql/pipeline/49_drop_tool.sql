-- CREATE TOOL IF NOT EXISTS never updates an existing tool, so a changed allow-list (50) would
-- not take effect. Terraform re-runs this file, then 50, whenever the agent or its tools change.
DROP TOOL IF EXISTS bidsentinel_tools;
