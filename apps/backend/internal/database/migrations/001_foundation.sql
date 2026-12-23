-- Two restricted roles. Neither owns the tables, so row-level security applies to both.
-- Roles belong to the whole cluster, so they may already exist. The migrate mode sets their passwords.
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agentplatform_app') THEN
    CREATE ROLE agentplatform_app NOLOGIN;
  END IF;
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'agentplatform_system') THEN
    CREATE ROLE agentplatform_system NOLOGIN;
  END IF;
EXCEPTION WHEN duplicate_object OR unique_violation THEN
  NULL; -- another database in this cluster created them at the same moment
END $$;

GRANT USAGE ON SCHEMA public TO agentplatform_app, agentplatform_system;

-- The tenant of the current transaction. NULL when unset, which matches no rows.
CREATE FUNCTION current_tenant() RETURNS text
LANGUAGE sql STABLE PARALLEL SAFE
AS $$ SELECT nullif(current_setting('app.tenant_id', true), '') $$;

CREATE TABLE tenants (
  id         text PRIMARY KEY CHECK (length(id) BETWEEN 1 AND 128),
  name       text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE executions (
  id             uuid PRIMARY KEY,
  tenant_id      text NOT NULL REFERENCES tenants (id),
  user_id        text NOT NULL,
  user_role      text NOT NULL,
  agent          text NOT NULL,
  state          text NOT NULL CHECK (state IN (
                   'CREATED', 'QUEUED', 'RUNNING', 'WAITING_FOR_TOOL', 'WAITING_FOR_APPROVAL',
                   'PAUSED', 'COMPLETED', 'FAILED', 'CANCELLED', 'TIMED_OUT')),
  version        bigint NOT NULL DEFAULT 1,
  input          jsonb NOT NULL,
  limits         jsonb NOT NULL,
  last_event_seq bigint NOT NULL DEFAULT 0,
  traceparent    text NOT NULL DEFAULT '',
  created_at     timestamptz NOT NULL,
  updated_at     timestamptz NOT NULL
) WITH (fillfactor = 80);

-- IDs are UUIDv7, so ordering by id is ordering by creation time.
CREATE INDEX executions_tenant_idx ON executions (tenant_id, id DESC);
CREATE INDEX executions_tenant_user_idx ON executions (tenant_id, user_id, id DESC);

CREATE TABLE idempotency_keys (
  tenant_id    text NOT NULL,
  user_id      text NOT NULL,
  key          text NOT NULL,
  request_hash bytea NOT NULL,
  execution_id uuid NOT NULL,
  expires_at   timestamptz NOT NULL,
  PRIMARY KEY (tenant_id, user_id, key)
);
CREATE INDEX idempotency_keys_expiry_idx ON idempotency_keys (expires_at);

-- Append-only. seq is allocated from the locked executions row.
CREATE TABLE execution_events (
  tenant_id    text NOT NULL,
  execution_id uuid NOT NULL,
  seq          bigint NOT NULL,
  type         text NOT NULL,
  data         jsonb NOT NULL DEFAULT '{}',
  created_at   timestamptz NOT NULL,
  PRIMARY KEY (execution_id, seq, created_at)
) PARTITION BY RANGE (created_at);
CREATE TABLE execution_events_default PARTITION OF execution_events DEFAULT;

CREATE TABLE outbox (
  id           uuid PRIMARY KEY,
  tenant_id    text NOT NULL,
  kind         text NOT NULL,
  payload      jsonb NOT NULL,
  available_at timestamptz NOT NULL
);
CREATE INDEX outbox_ready_idx ON outbox (available_at, id);

-- Creates daily partitions from today to today + days_ahead and drops those older than keep_days.
-- It runs with the owner's rights, so the scheduler needs no DDL permission. Table names are fixed.
CREATE FUNCTION maintain_event_partitions(days_ahead int, keep_days int) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp
AS $$
DECLARE
  today date := (now() AT TIME ZONE 'UTC')::date;
  d     date;
  part  text;
BEGIN
  IF days_ahead NOT BETWEEN 0 AND 30 OR keep_days < 1 THEN
    RAISE EXCEPTION 'invalid partition window';
  END IF;
  PERFORM pg_advisory_xact_lock(hashtext('maintain_event_partitions'));
  FOR i IN 0..days_ahead LOOP
    d := today + i;
    part := 'execution_events_' || to_char(d, 'YYYYMMDD');
    IF to_regclass('public.' || part) IS NULL THEN
      EXECUTE format('CREATE TABLE %I PARTITION OF execution_events FOR VALUES FROM (%L) TO (%L)',
        part, d::text || ' 00:00:00+00', (d + 1)::text || ' 00:00:00+00');
    END IF;
  END LOOP;
  FOR part IN
    SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
    WHERE i.inhparent = 'public.execution_events'::regclass
      AND c.relname ~ '^execution_events_[0-9]{8}$'
      AND to_date(right(c.relname, 8), 'YYYYMMDD') < today - keep_days
  LOOP
    EXECUTE format('DROP TABLE %I', part);
  END LOOP;
END $$;
REVOKE ALL ON FUNCTION maintain_event_partitions(int, int) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION maintain_event_partitions(int, int) TO agentplatform_system;
SELECT maintain_event_partitions(7, 30);

-- Second barrier for tenant isolation. The first is the tenant filter in every query.
ALTER TABLE tenants ENABLE ROW LEVEL SECURITY;
ALTER TABLE executions ENABLE ROW LEVEL SECURITY;
ALTER TABLE idempotency_keys ENABLE ROW LEVEL SECURITY;
ALTER TABLE execution_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE outbox ENABLE ROW LEVEL SECURITY;

CREATE POLICY tenant_isolation ON tenants TO agentplatform_app USING (id = current_tenant());
CREATE POLICY tenant_isolation ON executions TO agentplatform_app
  USING (tenant_id = current_tenant()) WITH CHECK (tenant_id = current_tenant());
CREATE POLICY tenant_isolation ON idempotency_keys TO agentplatform_app
  USING (tenant_id = current_tenant()) WITH CHECK (tenant_id = current_tenant());
CREATE POLICY tenant_isolation ON execution_events TO agentplatform_app
  USING (tenant_id = current_tenant()) WITH CHECK (tenant_id = current_tenant());
CREATE POLICY tenant_isolation ON outbox FOR INSERT TO agentplatform_app
  WITH CHECK (tenant_id = current_tenant());

GRANT SELECT ON tenants TO agentplatform_app;
GRANT SELECT, INSERT, UPDATE ON executions TO agentplatform_app;
GRANT SELECT, INSERT, UPDATE ON idempotency_keys TO agentplatform_app;
GRANT SELECT, INSERT ON execution_events TO agentplatform_app;
GRANT INSERT ON outbox TO agentplatform_app;

-- The scheduler works across tenants, but only on the tables it needs.
CREATE POLICY system_access ON outbox TO agentplatform_system USING (true) WITH CHECK (true);
CREATE POLICY system_access ON idempotency_keys TO agentplatform_system USING (true);
GRANT SELECT, UPDATE, DELETE ON outbox TO agentplatform_system;
GRANT SELECT, DELETE ON idempotency_keys TO agentplatform_system;

---- create above / drop below ----

DROP FUNCTION maintain_event_partitions(int, int);
DROP TABLE outbox, execution_events, idempotency_keys, executions, tenants;
DROP FUNCTION current_tenant();
-- The roles stay: other databases in the cluster may use them.
