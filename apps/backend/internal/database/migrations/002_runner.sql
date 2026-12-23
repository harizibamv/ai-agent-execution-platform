-- The state table. internal/model/state.go holds the same list, and a test compares the two.
CREATE FUNCTION valid_transition(old_state text, new_state text) RETURNS boolean
LANGUAGE sql IMMUTABLE PARALLEL SAFE
AS $$
  SELECT CASE old_state
    WHEN 'CREATED' THEN new_state = 'QUEUED'
    WHEN 'QUEUED' THEN new_state IN ('RUNNING', 'CANCELLED', 'TIMED_OUT', 'FAILED')
    WHEN 'RUNNING' THEN new_state IN ('WAITING_FOR_TOOL', 'WAITING_FOR_APPROVAL', 'QUEUED', 'PAUSED',
                                      'COMPLETED', 'FAILED', 'CANCELLED', 'TIMED_OUT')
    WHEN 'WAITING_FOR_TOOL' THEN new_state IN ('RUNNING', 'QUEUED', 'FAILED')
    WHEN 'WAITING_FOR_APPROVAL' THEN new_state IN ('QUEUED', 'CANCELLED', 'TIMED_OUT')
    WHEN 'PAUSED' THEN new_state IN ('QUEUED', 'CANCELLED', 'TIMED_OUT')
    ELSE false
  END
$$;

CREATE FUNCTION check_transition() RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
  RAISE EXCEPTION 'execution % cannot go from % to %', OLD.id, OLD.state, NEW.state USING ERRCODE = 'check_violation';
END $$;

CREATE TRIGGER executions_transition BEFORE UPDATE OF state ON executions
FOR EACH ROW WHEN (OLD.state <> NEW.state AND NOT valid_transition(OLD.state, NEW.state))
EXECUTE FUNCTION check_transition();

ALTER TABLE executions
  ADD COLUMN steps            int NOT NULL DEFAULT 0,
  ADD COLUMN failures         int NOT NULL DEFAULT 0,     -- failed steps in a row
  ADD COLUMN recoveries       int NOT NULL DEFAULT 0,     -- crashes since the last checkpoint
  ADD COLUMN active_ms        bigint NOT NULL DEFAULT 0,  -- time held by a worker
  ADD COLUMN active_since     timestamptz,
  ADD COLUMN cancel_requested boolean NOT NULL DEFAULT false,
  ADD COLUMN pause_requested  boolean NOT NULL DEFAULT false,
  ADD COLUMN lease_owner      text,
  ADD COLUMN lease_token      bigint NOT NULL DEFAULT 0,  -- the fencing token; it only grows
  ADD COLUMN lease_expires_at timestamptz,
  ADD COLUMN queued_at        timestamptz NOT NULL DEFAULT now(),
  ADD COLUMN redispatch_at    timestamptz NOT NULL DEFAULT now(),
  ADD COLUMN redispatches     int NOT NULL DEFAULT 0,
  ADD COLUMN result           jsonb,
  ADD COLUMN error_code       text NOT NULL DEFAULT '',
  ADD COLUMN finished_at      timestamptz;

-- lease_expires_at is not indexed on purpose: renewals then stay heap-only updates.
CREATE INDEX executions_active_idx ON executions (state)
  WHERE state IN ('QUEUED', 'RUNNING', 'WAITING_FOR_TOOL');
CREATE INDEX executions_parked_idx ON executions (created_at)
  WHERE state IN ('QUEUED', 'PAUSED', 'WAITING_FOR_APPROVAL');
CREATE INDEX executions_parked_cancel_idx ON executions (id)
  WHERE cancel_requested AND state IN ('QUEUED', 'PAUSED', 'WAITING_FOR_APPROVAL');

CREATE TABLE execution_steps (
  tenant_id    text NOT NULL,
  execution_id uuid NOT NULL REFERENCES executions (id) ON DELETE CASCADE,
  seq          int NOT NULL,
  kind         text NOT NULL,
  state        text NOT NULL CHECK (state IN ('DONE', 'FAILED')),
  worker       text NOT NULL,
  started_at   timestamptz NOT NULL,
  finished_at  timestamptz NOT NULL,
  PRIMARY KEY (execution_id, seq)
);

-- Each checkpoint is complete, so resuming reads only the newest one.
CREATE TABLE checkpoints (
  tenant_id    text NOT NULL,
  execution_id uuid NOT NULL,
  seq          int NOT NULL,
  data         jsonb NOT NULL,
  created_at   timestamptz NOT NULL,
  PRIMARY KEY (execution_id, seq, created_at)
) PARTITION BY RANGE (created_at);
CREATE TABLE checkpoints_default PARTITION OF checkpoints DEFAULT;

ALTER TABLE execution_steps ENABLE ROW LEVEL SECURITY;
ALTER TABLE checkpoints ENABLE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON execution_steps TO agentplatform_app
  USING (tenant_id = current_tenant()) WITH CHECK (tenant_id = current_tenant());
CREATE POLICY tenant_isolation ON checkpoints TO agentplatform_app
  USING (tenant_id = current_tenant()) WITH CHECK (tenant_id = current_tenant());
GRANT SELECT, INSERT ON execution_steps, checkpoints TO agentplatform_app;

-- A worker renews its leases for all tenants in one statement, which row-level security would not allow.
-- It can only extend a lease whose owner and token it already knows, and never one that has expired.
CREATE FUNCTION renew_leases(owner text, ids uuid[], tokens bigint[], ttl interval) RETURNS SETOF uuid
LANGUAGE sql SECURITY DEFINER SET search_path = public, pg_temp
AS $$
  UPDATE executions e SET lease_expires_at = clock_timestamp() + ttl
  FROM unnest(ids, tokens) AS held (id, token)
  WHERE e.id = held.id AND e.lease_token = held.token AND e.lease_owner = owner
    AND e.lease_expires_at > clock_timestamp()
  RETURNING e.id
$$;
REVOKE ALL ON FUNCTION renew_leases(text, uuid[], bigint[], interval) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION renew_leases(text, uuid[], bigint[], interval) TO agentplatform_app;

-- The scheduler recovers runs of every tenant, but cannot read what customers wrote.
CREATE POLICY system_access ON executions TO agentplatform_system USING (true) WITH CHECK (true);
CREATE POLICY system_access ON execution_events FOR INSERT TO agentplatform_system WITH CHECK (true);
GRANT SELECT (id, tenant_id, state, version, created_at, updated_at, last_event_seq, recoveries, active_ms, active_since,
              cancel_requested, lease_token, lease_expires_at, queued_at, redispatch_at, redispatches),
      UPDATE (state, version, updated_at, last_event_seq, recoveries, active_ms, active_since, lease_owner,
              lease_expires_at, queued_at, redispatch_at, redispatches, error_code, finished_at)
  ON executions TO agentplatform_system;
GRANT INSERT ON execution_events, outbox TO agentplatform_system;

-- Replaces maintain_event_partitions, now that two tables are partitioned.
DROP FUNCTION maintain_event_partitions(int, int);
CREATE FUNCTION maintain_partitions(parent text, days_ahead int, keep_days int) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = public, pg_temp
AS $$
DECLARE
  today date := (now() AT TIME ZONE 'UTC')::date;
  d     date;
  part  text;
BEGIN
  IF parent NOT IN ('execution_events', 'checkpoints') OR days_ahead NOT BETWEEN 0 AND 30 OR keep_days < 1 THEN
    RAISE EXCEPTION 'invalid partition request';
  END IF;
  PERFORM pg_advisory_xact_lock(hashtext('maintain_partitions'));
  FOR i IN 0..days_ahead LOOP
    d := today + i;
    part := parent || '_' || to_char(d, 'YYYYMMDD');
    IF to_regclass('public.' || part) IS NULL THEN
      EXECUTE format('CREATE TABLE %I PARTITION OF %I FOR VALUES FROM (%L) TO (%L)',
        part, parent, d::text || ' 00:00:00+00', (d + 1)::text || ' 00:00:00+00');
    END IF;
  END LOOP;
  FOR part IN
    SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
    WHERE i.inhparent = ('public.' || parent)::regclass
      AND c.relname ~ ('^' || parent || '_[0-9]{8}$')
      AND to_date(right(c.relname, 8), 'YYYYMMDD') < today - keep_days
  LOOP
    EXECUTE format('DROP TABLE %I', part);
  END LOOP;
END $$;
REVOKE ALL ON FUNCTION maintain_partitions(text, int, int) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION maintain_partitions(text, int, int) TO agentplatform_system;
SELECT maintain_partitions('checkpoints', 7, 7);

---- create above / drop below ----

DO $$ BEGIN RAISE EXCEPTION 'migration 002 cannot be reversed: restore a backup instead'; END $$;
