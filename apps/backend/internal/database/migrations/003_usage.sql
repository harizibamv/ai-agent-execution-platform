-- A reservation is made in the commit before a model call. If the worker dies during the call, the
-- scheduler counts the whole reservation as spent, so crashes cannot hide usage.
ALTER TABLE executions
  ADD COLUMN model_calls            int NOT NULL DEFAULT 0,
  ADD COLUMN tokens_used            bigint NOT NULL DEFAULT 0,
  ADD COLUMN cost_used_nano_usd     bigint NOT NULL DEFAULT 0,
  ADD COLUMN reserved_tokens        bigint NOT NULL DEFAULT 0,
  ADD COLUMN reserved_cost_nano_usd bigint NOT NULL DEFAULT 0;
GRANT SELECT (model_calls, tokens_used, cost_used_nano_usd, reserved_tokens, reserved_cost_nano_usd),
      UPDATE (model_calls, tokens_used, cost_used_nano_usd, reserved_tokens, reserved_cost_nano_usd)
  ON executions TO agentplatform_system;

CREATE TABLE llm_calls (
  id                 uuid PRIMARY KEY,
  tenant_id          text NOT NULL,
  execution_id       uuid NOT NULL REFERENCES executions (id) ON DELETE CASCADE,
  step               int NOT NULL,
  model              text NOT NULL,
  purpose            text NOT NULL,
  input_tokens       bigint NOT NULL,
  cache_read_tokens  bigint NOT NULL,
  cache_write_tokens bigint NOT NULL,
  output_tokens      bigint NOT NULL,
  cost_nano_usd      bigint NOT NULL,
  latency_ms         bigint NOT NULL,
  created_at         timestamptz NOT NULL
);
CREATE INDEX llm_calls_execution_idx ON llm_calls (execution_id);
ALTER TABLE llm_calls ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON llm_calls TO agentplatform_app
  USING (tenant_id = current_tenant()) WITH CHECK (tenant_id = current_tenant());
GRANT SELECT, INSERT ON llm_calls TO agentplatform_app;

---- create above / drop below ----

DROP TABLE llm_calls;
ALTER TABLE executions DROP COLUMN model_calls, DROP COLUMN tokens_used, DROP COLUMN cost_used_nano_usd,
  DROP COLUMN reserved_tokens, DROP COLUMN reserved_cost_nano_usd;
