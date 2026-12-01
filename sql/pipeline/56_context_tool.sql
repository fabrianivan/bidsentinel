-- Lets the agent read Lightning Tables (live current state) through the Real-Time Context Engine.
CREATE TOOL IF NOT EXISTS bidsentinel_context
USING CONNECTION `${context_connection}`
WITH (
  'type' = 'mcp',
  'allowed_tools' = 'getMetadata,queryData',
  'request_timeout' = '30'
);
