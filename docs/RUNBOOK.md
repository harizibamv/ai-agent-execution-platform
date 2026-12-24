# Runbook

For the local stack. Alerts: http://127.0.0.1:18030/alerts. Dashboard: http://127.0.0.1:18040. Traces: http://127.0.0.1:18050.

Each alert in `deploy/monitoring/alerts.yml` has a section here with the same name, and a test checks that. No alert receiver is configured, so somebody has to look, or connect Alertmanager.

## First look

```sh
docker compose ps
docker compose logs --since 10m worker scheduler api | grep -E '"level":"(warn|error)"'
curl -s http://127.0.0.1:18000/readyz
alias db='docker compose exec postgres psql -U postgres -d agentplatform'
db -c "SELECT state, error_code, count(*) FROM executions WHERE created_at > now() - interval '1 hour' GROUP BY 1, 2 ORDER BY 3 DESC"
```

What happened to one run. The trace ID also finds its log lines and its trace:

```sh
db -c "SELECT state, error_code, recoveries, steps, lease_owner, lease_expires_at, open_operation, split_part(traceparent, '-', 2) AS trace FROM executions WHERE id = '<run>'"
db -c "SELECT seq, type, created_at FROM execution_events WHERE execution_id = '<run>' ORDER BY seq"
db -c "SELECT id, tool, state, amount_paise, provider_ref, error_code FROM tool_calls WHERE execution_id = '<run>'"
```

**Never do these:** change `executions.state` by hand, delete rows from `outbox`, or send a refund again under a new key. Each of them can break the rule that a refund is paid once.

## UnresolvedActions

**Means:** a run failed with `OPERATION_UNRESOLVED`. The refund or message was sent, and the provider gave no clear answer. **Money may have moved.**

The scheduler asks the provider again every minute and closes the action if it finds it. It never sends it again. The order's refund limit counts the open amount, so no second refund is possible meanwhile.

1. List the open actions:
   ```sh
   db -c "SELECT c.id, c.tenant_id, c.execution_id, c.tool, c.order_id, c.amount_paise, c.created_at FROM tool_calls c JOIN executions e ON e.open_operation = c.id WHERE e.state = 'FAILED' AND c.state = 'UNKNOWN'"
   ```
2. Is the provider up? If not, wait: the action closes itself once the provider answers and knows it.
3. If the provider is up and the alert stays, it does not know the key (`c.id`). Ask the provider's support to confirm **in writing** that the request will not be carried out any more.
4. Only then close it. Both updates belong in one transaction:
   ```sql
   BEGIN;
   UPDATE tool_calls SET state = 'FAILED', error_code = 'CLOSED_BY_OPERATOR', updated_at = now() WHERE id = '<action>' AND state = 'UNKNOWN';
   UPDATE executions SET open_operation = NULL, version = version + 1, updated_at = now() WHERE open_operation = '<action>' AND state = 'FAILED';
   COMMIT;
   ```
   Each must report `UPDATE 1`; otherwise roll back. The customer can then submit a new request.

## SchedulerSilent

**Means:** a scheduler task has not succeeded for a minute. Without the scheduler, new runs do not start and crashed ones do not resume. Nothing is lost.

1. `docker compose ps scheduler` and `docker compose logs --tail 50 scheduler`. The label `task` names the task that fails.
2. Not running: `docker compose up -d scheduler`. Several schedulers can run at once.
3. Running with database errors: see [PostgreSQL is down](#postgresql-is-down). With Redis errors: see OutboxBehind.

## OutboxBehind

**Means:** messages wait more than 30 s for the queue. Almost always Redis is down or full.

1. `docker compose exec redis redis-cli ping`, then `redis-cli info memory`. Redis refuses writes at `maxmemory`, on purpose: evicting queue data would hide the problem.
2. Restart Redis. **Losing its data is safe:** runs that are queued for more than 10 s are sent again. Submissions keep working all the time, with stricter rate limits.
3. Redis is healthy: the scheduler is the problem, see SchedulerSilent.

## QueueDelayHigh

**Means:** runs wait more than 10 s for a worker (p99).

1. Compare "Runs held by each worker" with the limit of 200 per worker. At the limit: add workers with `docker compose up -d --scale worker=4`. One worker process finished about 80 short runs per second in the load test, see `RESULTS.md`.
2. Below the limit, with high step durations: look at PostgreSQL and at "Model call duration".
3. Check the connections: each process opens up to 20, and PostgreSQL allows 100 here. More than three workers need a higher `max_connections` or a smaller `AGENTPLATFORM_DATABASE__MAX_OPEN_CONNS`.
4. One tenant sends too much: lower its quota, `UPDATE tenants SET max_active_runs = 200 WHERE id = '<tenant>'`. It works within seconds.

## WorkersCrash

**Means:** more than five runs lost their worker in 10 minutes. A run resumes about 17 s after its worker stops answering. After five recoveries without progress it fails with `RECOVERY_EXHAUSTED`.

1. `docker compose ps -a worker`. Exit code 137 is a kill, usually for memory: `docker inspect -f '{{.State.OOMKilled}}' <container>`.
2. Look for `agent panicked` and for `lease lost` in the logs. `lease lost` without a crash means that the worker froze or could not reach PostgreSQL for 15 s.
3. If the crashes began with a deployment, go back to the previous image. Runs continue from their checkpoints.

## RunsFail

**Means:** more than 5% of the runs end as FAILED.

| `error_code` | Cause | Do |
|---|---|---|
| `STEP_FAILED` | Three failed steps in a row, mostly the model | Read `step failed` in the logs; check the provider's status and the API key |
| `OPERATION_UNRESOLVED` | Unknown outcome of an action | See UnresolvedActions |
| `RECOVERY_EXHAUSTED` | The run's worker died again and again | See WorkersCrash; perhaps this run kills it |
| a limit | Steps, tokens or cost used up | Look at one run's events; a loop in the model shows as repeated tool calls |

Failed runs are not repeated automatically. The customer submits again with a new idempotency key.

## PostgreSQL is down

`/readyz` answers 503 and so does the API. Workers repeat a commit for about 12 s, then give the run up, and it resumes later. Start PostgreSQL again; nothing else is needed. After a restore from a backup, refunds made after the backup are missing from the database: compare with the provider's list **before** starting the workers.

## Stop everything at once

To stop new actions while something is investigated: `docker compose stop worker`. Runs stay where they are, submissions are still accepted, and work continues with `docker compose start worker`.
