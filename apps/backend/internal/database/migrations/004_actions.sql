-- Actions with an effect outside this platform. The row is written before the provider is called, and its
-- ID is the provider's idempotency key.
CREATE TABLE tool_calls (
  id           uuid PRIMARY KEY,
  tenant_id    text NOT NULL,
  execution_id uuid NOT NULL REFERENCES executions (id) ON DELETE CASCADE,
  tool         text NOT NULL,
  args         jsonb NOT NULL,
  args_hash    bytea NOT NULL,
  state        text NOT NULL CHECK (state IN ('PROPOSED', 'DENIED', 'DISPATCHED', 'UNKNOWN', 'SUCCEEDED', 'FAILED')),
  order_id     text NOT NULL DEFAULT '',
  reason       text NOT NULL DEFAULT '',
  amount_paise bigint NOT NULL DEFAULT 0 CHECK (amount_paise >= 0),
  provider_ref text NOT NULL DEFAULT '',
  error_code   text NOT NULL DEFAULT '',
  created_at   timestamptz NOT NULL,
  updated_at   timestamptz NOT NULL
);
CREATE INDEX tool_calls_execution_idx ON tool_calls (execution_id, id);
CREATE INDEX tool_calls_refunds_idx ON tool_calls (tenant_id, order_id) WHERE tool = 'issue_refund';
CREATE INDEX tool_calls_open_idx ON tool_calls (updated_at) WHERE state IN ('DISPATCHED', 'UNKNOWN');

CREATE TABLE approvals (
  id            uuid PRIMARY KEY,
  tenant_id     text NOT NULL,
  execution_id  uuid NOT NULL REFERENCES executions (id) ON DELETE CASCADE,
  tool_call_id  uuid NOT NULL UNIQUE REFERENCES tool_calls (id) ON DELETE CASCADE,
  tool          text NOT NULL,
  args          jsonb NOT NULL,
  args_hash     bytea NOT NULL,
  evidence      jsonb NOT NULL,
  required_role text NOT NULL,
  requested_by  text NOT NULL,
  state         text NOT NULL CHECK (state IN ('REQUESTED', 'APPROVED', 'REJECTED', 'EXPIRED', 'CONSUMED')),
  decided_by    text NOT NULL DEFAULT '',
  reason        text NOT NULL DEFAULT '',
  decided_at    timestamptz,
  expires_at    timestamptz NOT NULL,
  created_at    timestamptz NOT NULL,
  CHECK (decided_by <> requested_by)
);
CREATE INDEX approvals_tenant_idx ON approvals (tenant_id, id DESC);
CREATE INDEX approvals_execution_idx ON approvals (execution_id);
CREATE INDEX approvals_expiry_idx ON approvals (expires_at) WHERE state = 'REQUESTED';

-- An approval moves forward only, whatever statement tries to change it.
CREATE FUNCTION check_approval() RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
  RAISE EXCEPTION 'approval % cannot go from % to %', OLD.id, OLD.state, NEW.state USING ERRCODE = 'check_violation';
END $$;
CREATE TRIGGER approvals_transition BEFORE UPDATE OF state ON approvals
FOR EACH ROW WHEN (OLD.state <> NEW.state AND NOT (
  (OLD.state = 'REQUESTED' AND NEW.state IN ('APPROVED', 'REJECTED', 'EXPIRED')) OR
  (OLD.state = 'APPROVED' AND NEW.state = 'CONSUMED')))
EXECUTE FUNCTION check_approval();

-- The action whose outcome is not recorded yet. A run cannot end or pause as if nothing had happened.
ALTER TABLE executions ADD COLUMN open_operation uuid,
  ADD CONSTRAINT executions_open_operation CHECK (
    open_operation IS NULL OR state IN ('RUNNING', 'WAITING_FOR_TOOL', 'QUEUED', 'FAILED'));

ALTER TABLE tool_calls ENABLE ROW LEVEL SECURITY;
ALTER TABLE approvals ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON tool_calls TO agentplatform_app
  USING (tenant_id = current_tenant()) WITH CHECK (tenant_id = current_tenant());
CREATE POLICY tenant_isolation ON approvals TO agentplatform_app
  USING (tenant_id = current_tenant()) WITH CHECK (tenant_id = current_tenant());
GRANT SELECT, INSERT, UPDATE ON tool_calls, approvals TO agentplatform_app;

-- The scheduler expires approvals and checks unresolved actions, but cannot read arguments or evidence.
CREATE POLICY system_access ON tool_calls TO agentplatform_system USING (true) WITH CHECK (true);
CREATE POLICY system_access ON approvals TO agentplatform_system USING (true) WITH CHECK (true);
GRANT SELECT (id, tenant_id, execution_id, tool, state, created_at, updated_at),
      UPDATE (state, provider_ref, error_code, updated_at) ON tool_calls TO agentplatform_system;
GRANT SELECT (id, tenant_id, execution_id, tool_call_id, state, expires_at), UPDATE (state) ON approvals TO agentplatform_system;
GRANT SELECT (open_operation), UPDATE (open_operation) ON executions TO agentplatform_system;

---- create above / drop below ----

DO $$ BEGIN RAISE EXCEPTION 'migration 004 cannot be reversed: it holds the refund record'; END $$;
