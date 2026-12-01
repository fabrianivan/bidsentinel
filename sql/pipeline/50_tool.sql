-- The MCP tools the agent may call. investigate_vendors bundles the four per-vendor lookups
-- (profile, related vendors, bid history, auditor rulings) into one call for all vendors.
-- IF NOT EXISTS never changes an existing tool: on an environment created before
-- investigate_vendors existed, run ALTER TOOL bidsentinel_tools SET (...) once with this list.
CREATE TOOL IF NOT EXISTS bidsentinel_tools
USING CONNECTION `${mcp_connection}`
WITH (
  'type' = 'mcp',
  'allowed_tools' = 'investigate_vendors,get_vendor_profile,find_related_vendors,get_bid_history,search_past_cases,get_auditor_rulings,send_alert',
  'request_timeout' = '30'
);
