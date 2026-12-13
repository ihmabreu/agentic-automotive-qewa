-- Claude hosted in Confluent (Managed Model Inference): no provider account, key, or connection to manage.
-- 4096 output tokens: room for an 8D draft. The prompts ask for short answers, so most runs use far fewer.
CREATE MODEL IF NOT EXISTS qewa_reasoning_model
INPUT (prompt STRING)
OUTPUT (response STRING)
WITH (
  'provider' = 'confluent',
  'task' = 'text_generation',
  'confluent.model' = 'anthropic.claude-sonnet-4-6',
  'confluent.input_format' = 'confluent-chat',
  'confluent.params.max_tokens' = '4096'
);

-- The live context of every agent: the Real-Time Context Engine MCP server, which queries Lightning Tables.
-- `uv run qewa-deploy` creates `rtce-connection` through the Flink REST API (streamable HTTP, Global API key),
-- so no secret appears in SQL. The agents may only read: getMetadata and queryData.
CREATE TOOL IF NOT EXISTS fleet_live_context
USING CONNECTION `rtce-connection`
WITH (
  'type' = 'mcp',
  'allowed_tools' = 'getMetadata,queryData',
  'request_timeout' = '30'
);
