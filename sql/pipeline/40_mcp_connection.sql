-- Connection to the BidSentinel MCP server (bearer token, streamable HTTP).
-- Confluent redacts the token in stored statement text ('token' = '******').
CREATE CONNECTION `${mcp_connection}`
WITH (
  'type' = 'mcp_server',
  'endpoint' = '${mcp_endpoint}',
  'token' = '${mcp_token}',
  'transport-type' = 'STREAMABLE_HTTP'
);
