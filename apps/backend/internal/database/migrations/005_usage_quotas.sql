ALTER TABLE tenants
  ADD COLUMN max_active_runs         int NOT NULL DEFAULT 1000 CHECK (max_active_runs > 0),
  ADD COLUMN max_daily_cost_nano_usd bigint NOT NULL DEFAULT 100000000000 CHECK (max_daily_cost_nano_usd > 0);

-- Model use per hour, counted from llm_calls. Counting an hour again gives the same row.
CREATE TABLE usage_hourly (
  tenant_id     text NOT NULL REFERENCES tenants (id),
  hour          timestamptz NOT NULL,
  model_calls   bigint NOT NULL,
  tokens        bigint NOT NULL,
  cost_nano_usd bigint NOT NULL,
  PRIMARY KEY (tenant_id, hour)
);

-- What the quota check reads. It may be a few seconds old. Submissions never write to it, so a large
-- tenant's submissions do not wait for each other.
CREATE TABLE tenant_usage (
  tenant_id     text PRIMARY KEY REFERENCES tenants (id),
  day           date NOT NULL, -- UTC
  active_runs   int NOT NULL,
  model_calls   bigint NOT NULL,
  tokens        bigint NOT NULL,
  cost_nano_usd bigint NOT NULL,
  updated_at    timestamptz NOT NULL
);

CREATE INDEX llm_calls_created_idx ON llm_calls (created_at);

ALTER TABLE usage_hourly ENABLE ROW LEVEL SECURITY;
ALTER TABLE tenant_usage ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON usage_hourly TO agentplatform_app USING (tenant_id = current_tenant());
CREATE POLICY tenant_isolation ON tenant_usage TO agentplatform_app USING (tenant_id = current_tenant());
GRANT SELECT ON usage_hourly, tenant_usage TO agentplatform_app;

CREATE POLICY system_access ON usage_hourly TO agentplatform_system USING (true) WITH CHECK (true);
CREATE POLICY system_access ON tenant_usage TO agentplatform_system USING (true) WITH CHECK (true);
CREATE POLICY system_access ON llm_calls TO agentplatform_system USING (true) WITH CHECK (true);
GRANT SELECT, INSERT, UPDATE ON usage_hourly, tenant_usage TO agentplatform_system;
GRANT SELECT, INSERT ON llm_calls TO agentplatform_system;
CREATE POLICY system_access ON tenants TO agentplatform_system USING (true);
GRANT SELECT (id) ON tenants TO agentplatform_system;
GRANT SELECT (steps) ON executions TO agentplatform_system;

---- create above / drop below ----

DO $$ BEGIN RAISE EXCEPTION 'migration 005 cannot be reversed: restore a backup instead'; END $$;
