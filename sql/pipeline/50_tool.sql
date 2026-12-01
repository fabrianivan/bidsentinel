-- The MCP tools the agent may call.
CREATE TOOL IF NOT EXISTS bidsentinel_tools
USING CONNECTION `${mcp_connection}`
WITH (
  'type' = 'mcp',
  'allowed_tools' = 'get_vendor_profile,find_related_vendors,get_bid_history,search_past_cases,get_auditor_rulings,send_alert',
  'request_timeout' = '30'
);
