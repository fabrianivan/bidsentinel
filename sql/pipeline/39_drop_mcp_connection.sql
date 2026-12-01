-- Confluent does not allow ALTER CONNECTION to change an endpoint, and quick-tunnel
-- URLs change on every start. So a new endpoint means drop + recreate (same name;
-- tools that reference the connection keep working). Terraform re-runs this file and
-- the next one whenever mcp_endpoint changes.
DROP CONNECTION IF EXISTS `${mcp_connection}`;
