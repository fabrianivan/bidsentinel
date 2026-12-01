-- Connection to the BidSentinel MCP server (bearer token, streamable HTTP).
-- Confluent redacts the token in stored statement text ('token' = '******').
-- IF NOT EXISTS keeps re-runs harmless; a new endpoint goes through 39 (drop) first.
CREATE CONNECTION IF NOT EXISTS `${mcp_connection}`
WITH (
  'type' = 'mcp_server',
  'endpoint' = '${mcp_endpoint}',
  'token' = '${mcp_token}',
  'transport-type' = 'STREAMABLE_HTTP'
);
