-- Connection to the Real-Time Context Engine: Confluent's managed MCP server that serves
-- Lightning Tables to agents. Basic auth with a Global API key owned by the app service
-- account (so it only sees what that account may read). Confluent redacts the password.
CREATE CONNECTION IF NOT EXISTS `${context_connection}`
WITH (
  'type' = 'mcp_server',
  'endpoint' = '${context_endpoint}',
  'username' = '${context_key}',
  'password' = '${context_secret}',
  'transport-type' = 'STREAMABLE_HTTP'
);
