# AI Agent Execution Platform: Design

Status: **approved 2026-12-28**. `docs/PROGRESS.md` says what is built. Every performance figure here is a design target or an estimate; none is a measurement. Measurements are in `docs/RESULTS.md`.

Contents: [1 Requirements](#1-requirements) · [2 Capacity](#2-capacity-arithmetic) · [3 Architecture](#3-architecture) · [4 State machine](#4-state-machine) · [5 Execution protocol](#5-execution-protocol) · [6 Side effects](#6-side-effects-and-approval) · [7 Agent loop](#7-agent-loop) · [8 Data model](#8-data-model) · [9 API and events](#9-api-and-event-contracts) · [10 Failures](#10-failure-table) · [11 Security](#11-trust-boundaries-and-threats) · [12 Observability](#12-observability) · [13 Decisions](#13-main-decisions) · [14 Diagram coverage](#14-diagram-coverage) · [15 Testing](#15-how-each-rule-is-proved) · [16 Milestones](#16-milestones) · [17 Production topology](#17-production-topology) · [18 Boilerplate review](#18-boilerplate-review)

## 1. Requirements

A service accepts a task, runs an AI agent on background workers, calls tools safely, waits for human approval and recovers from crashes. **The model proposes; Go code decides, stores and enforces.**

First use case: a customer reports a late order or a missing item. The agent reads the order, the delivery timeline and the refund policy, then replies or proposes a refund. Refunds above ₹500 wait for a support lead.

**Must hold** (each has a named test, see section 15):

| ID | Rule |
|---|---|
| R1 | A refund is issued at most once per approved action. An unknown outcome is checked with the provider before any retry. |
| R2 | Only transitions in the table are possible. A model reply can never set the run's state. |
| R3 | A worker with an expired lease cannot commit anything. |
| R4 | A side-effecting tool never runs without passing schema, authorization and policy checks in Go. |
| R5 | An approval works once, only for the exact arguments, only before expiry, never for the requester. |
| R6 | A run cannot exceed its step, token, cost or time limits. |
| R7 | Tenant A cannot read, change or detect tenant B's runs. |
| R8 | Same idempotency key and body returns the same run; a different body returns a conflict. |

**Non-goals:** multi-agent coordination, long-term semantic memory, a code or browser sandbox, a general workflow engine, SDKs, a frontend, Kubernetes manifests, Terraform, multi-region.

## 2. Capacity arithmetic

### Load (planning assumptions from the brief; the arithmetic checks out)

| Quantity | Calculation | Result |
|---|---|---|
| Runs per day | 3,000,000 × 5% | 150,000 |
| Busiest hour | 150,000 × 15% | 22,500/h = 6.25/s |
| Design burst | given | 50 submissions/s (8× the busy-hour average) |
| Active runs in a sustained burst | 50/s × 40 s | 2,000 |
| Step commits in a sustained burst | 50/s × 6 | 300/s |

### What that means for each component (estimates)

| Component | Calculation | Result |
|---|---|---|
| Row writes | 300 steps/s × about 5 rows (run, step, checkpoint, events) | about 1,500/s, plus submissions |
| Lease renewals | 2,000 runs ÷ 5 s, batched into one statement per worker | 400 row updates/s in 2 statements/s for 10 workers |
| Busy DB connections | 350 transactions/s × about 10 ms | about 4; pools are sized for tail latency, not the average |
| Worker processes | 2,000 runs ÷ 200 concurrent runs each | 10, plus 2 or 3 spare. Runs mostly wait on I/O. The load test confirmed 200 per process, see `RESULTS.md`. |
| Events | 150,000 × about 15 × 500 B | 2.25 M rows, about 1.1 GB/day |
| Checkpoints | 150,000 × 6 × about 4 KB | 900,000 rows, about 3.6 GB/day |

A 30-day event window is about 34 GB and a 7-day checkpoint window about 25 GB, before indexes. One PostgreSQL primary with a replica should be enough at this scale; sharding is not needed.

### Model cost is the largest number in this design

`claude-opus-5-6` is listed at $4 per million input tokens and $20 per million output tokens (Anthropic docs, checked 2026-12-28). Assume 6 calls per run, each with 3,500 input and 300 output tokens:

- Input: 21,000 × $4/M = $0.084. Output: 1,800 × $20/M = $0.036. **About $0.12 per run.**
- At 150,000 runs/day that is **about $18,000/day**.

Thinking is always on for this model, and its tokens would add to the 300 output tokens assumed here; prompt caching would lower the input cost. The model is a config value, so a cheaper model can be evaluated before real use. Development, tests, load tests and the default demo use the fake provider and cost nothing.

### Service targets

| Target | Value | How |
|---|---|---|
| Submission p99 | < 200 ms | One short transaction; no Redis or model call that can block it |
| Resume after worker death | < 30 s | 15 s lease + 2 s reaper interval + about 1 s dispatch = about 18 s worst case |

## 3. Architecture

```mermaid
flowchart LR
    client[Client] -->|HTTPS| api
    lead[Support lead] -->|approve or reject| api

    subgraph platform[One Go binary, separate modes]
        api[api<br/>auth, limits, SSE]
        worker[worker × N<br/>agent loop, tool pipeline]
        sched[scheduler<br/>outbox relay, lease reaper,<br/>expiry, reconciler, retention]
    end

    pg[(PostgreSQL<br/>source of truth)]
    redis[(Redis<br/>Asynq wake-ups, rate limits,<br/>event notifications)]

    api -->|run + event + outbox, one transaction| pg
    sched -->|read outbox| pg
    sched -->|publish| redis
    redis -->|wake-up: run X is ready| worker
    worker -->|claim, commit steps| pg
    redis -.->|new event hint| api

    worker --> llm[LLM provider<br/>fake or Anthropic]
    worker --> tools[Order, delivery, policy,<br/>refund, notification fakes]
```

| Mode | Job | Scales by |
|---|---|---|
| `api` | HTTP, authentication, SSE | Request rate and open streams |
| `worker` | Claims runs and executes steps | Active runs |
| `scheduler` | Relay, reaper, expiry, reconciliation, retention, quota rollup | Two for availability; work is taken with `FOR UPDATE SKIP LOCKED` |
| `migrate` | Applies migrations and exits | Runs once per release |
| `fakes` | Local order, delivery, policy, refund and notification services | Development only |
| `token` | Issues local development tokens | Development only; refuses to run in production |

### Main flow

```mermaid
sequenceDiagram
    autonumber
    participant C as Customer
    participant A as api
    participant P as PostgreSQL
    participant S as scheduler
    participant R as Redis
    participant W1 as worker 1
    participant W2 as worker 2
    participant L as Support lead
    participant F as Refund service

    C->>A: POST /executions (Idempotency-Key)
    A->>P: run QUEUED + event + outbox (one tx)
    A-->>C: 202 execution_id
    S->>P: read outbox
    S->>R: enqueue wake-up
    R->>W1: run X ready
    W1->>P: claim: RUNNING, lease token 1
    W1->>W1: plan, read order, timeline, policy
    W1->>P: commit each step
    Note over W1: worker 1 dies
    S->>P: lease expired: QUEUED + outbox
    R->>W2: run X ready
    W2->>P: claim: RUNNING, lease token 2
    W2->>W2: continue from last checkpoint
    W2->>P: refund ₹700 needs approval: WAITING_FOR_APPROVAL
    Note over W2: worker released
    L->>A: approve (args_hash)
    A->>P: APPROVED + run QUEUED + outbox (one tx)
    R->>W2: run X ready
    W2->>P: revalidate, consume approval, record operation (one tx)
    W2->>F: refund, idempotency key = tool_call_id
    F-->>W2: refund id
    W2->>P: SUCCEEDED + checkpoint
    W2->>P: message sent, COMPLETED
```

## 4. State machine

The table lives in Go as data. Every state change goes through one function that checks it, and a database trigger rejects any `UPDATE` whose old and new state are not in the same list, so a stray SQL statement cannot bypass it.

| From | To | Cause |
|---|---|---|
| CREATED | QUEUED | Submitted. The row is inserted as QUEUED, so CREATED is never visible. |
| QUEUED | RUNNING | Worker claims it |
| RUNNING | WAITING_FOR_TOOL | About to call a side-effecting tool |
| RUNNING | WAITING_FOR_APPROVAL | Policy requires a human |
| RUNNING | QUEUED | Lease expired, or worker shutting down |
| RUNNING | PAUSED | Operator pause |
| RUNNING | COMPLETED, FAILED, CANCELLED, TIMED_OUT | Termination check |
| WAITING_FOR_TOOL | RUNNING | Outcome known |
| WAITING_FOR_TOOL | QUEUED | Lease expired; the next worker reconciles first |
| WAITING_FOR_TOOL | FAILED | Outcome still unknown after bounded checks; escalated |
| WAITING_FOR_APPROVAL | QUEUED | Approved, rejected or expired |
| WAITING_FOR_APPROVAL | CANCELLED, TIMED_OUT | Cancel or deadline |
| QUEUED | CANCELLED, TIMED_OUT, FAILED | Cancel, deadline, or too many recoveries |
| PAUSED | QUEUED, CANCELLED, TIMED_OUT | Resume, cancel or deadline |

Differences from diagram 3:

- **Rejection goes to QUEUED, not RUNNING.** No worker holds the run while it waits, so a worker must claim it again.
- **WAITING_FOR_TOOL is used only for side-effecting tools.** It marks "an external effect may be in flight". Read-only calls stay in RUNNING, which saves two writes per call.

**A run with an unresolved operation cannot end as COMPLETED, CANCELLED or TIMED_OUT.** Cancel and deadline set a flag, and the outcome of the refund is settled first. Otherwise a customer could see "cancelled" after money had moved.

Other levels: step `PENDING → RUNNING → DONE | FAILED | SKIPPED`; tool call `PROPOSED → DISPATCHED | DENIED` (PROPOSED only while it waits for an approval), `DISPATCHED → SUCCEEDED | FAILED | UNKNOWN`, `UNKNOWN → SUCCEEDED | FAILED`; approval `REQUESTED → APPROVED | REJECTED | EXPIRED`, `APPROVED → CONSUMED`.

## 5. Execution protocol

**Dispatch.** An Asynq message only says "run X is ready". It carries no state. Losing one delays a run; duplicating one does nothing, because the claim succeeds only when the run is QUEUED.

**Claim.** One statement: `UPDATE ... SET state='RUNNING', lease_owner, lease_token = lease_token + 1, lease_expires_at = clock_timestamp() + 15s WHERE id AND tenant_id AND state='QUEUED'`. Zero rows means another worker has it, so the message is acknowledged.

**Commit.** The first statement of every worker transaction is:

```sql
UPDATE executions SET state = $new, version = version + 1, lease_expires_at = ...
WHERE id = $id AND tenant_id = $tenant
  AND version = $expected
  AND lease_token = $token
  AND lease_expires_at > clock_timestamp()
```

Zero rows means the worker lost the run: roll back, cancel its context, write nothing. The row lock is held until commit, so the reaper cannot take the run between the check and the commit. The step, checkpoint, event and outbox rows follow in the same transaction. Outbox rows are written only when a run needs a worker; event notifications go to Redis after the commit, because losing one only delays a stream.

**Renewal.** Every 5 s each worker renews all its leases in one statement, which also requires `lease_expires_at > clock_timestamp()`. An expired lease is never revived.

**Reaper.** Every 2 s the scheduler moves runs with expired leases to QUEUED and writes an outbox row. It also re-sends runs that have been QUEUED for more than 10 s without being claimed, which repairs a lost Redis; the wait doubles after each attempt. After 5 recoveries without a new checkpoint, the run becomes FAILED with `RECOVERY_EXHAUSTED`.

**Why Asynq's own recovery is not enough.** Asynq recovers a dead worker's task only once its lease has been expired for a further 30 seconds, so it misses the 30-second target. Asynq redelivery is therefore just a harmless duplicate. For the same reason the Asynq task ID is the **outbox row ID, never the execution ID**: a dead worker's task keeps its ID reserved, and reusing it would silently drop the recovery message.

**Clock.** Leases use only the database clock, so clock differences between machines do not matter. If that clock steps back, a lease that has just expired can become valid again. This is safe: if another worker has taken the run, the lease token has changed and the old worker is still rejected. In Docker Desktop on the loaded development laptop, steps of up to 1.7 s were measured. Production database hosts should slew their clock instead of stepping it. Everything else uses an injected Go clock.

**Shutdown.** On SIGTERM a worker stops claiming, finishes its current step, returns its runs to QUEUED and then closes its connections.

## 6. Side effects and approval

### Tool pipeline

`proposal → schema → authorization → policy → [approval] → record operation → dispatch → normalise`

A failure before dispatch returns a structured error to the model and nothing runs. The dispatcher accepts only an `AuthorizedCall`, a type with unexported fields that only the pipeline can construct. Skipping the checks is therefore a compile error, not a convention.

### Refund protocol

1. **Transaction A:** lock the order (`pg_advisory_xact_lock` on tenant and order), check that the refunds which the policy check assumed are still the current ones (if not, the step is repeated), consume the approval if one is needed, write the operation as DISPATCHED, move the run to WAITING_FOR_TOOL.
2. Call the provider with `Idempotency-Key = tool_call_id`.
3. **Transaction B:** record the result, checkpoint, return to RUNNING.

| Crash or fault | Recovery |
|---|---|
| Before A commits | Nothing was sent. The step is redone. |
| After A, before the call | Operation is DISPATCHED. Look up by key: absent. Send with the **same key**. |
| After the call, before B | Look up by key: found. Record it. No second call. |
| Timeout | Mark UNKNOWN, then look up as above. |
| A slow first request arrives after "absent" | The retry uses the same key, so the provider treats both as one refund. |
| Lookup keeps failing | Bounded retries, then FAILED with `OPERATION_UNRESOLVED` and an alert. The scheduler keeps checking. **It is never blindly retried.** |

**Limit of the guarantee:** fencing protects our database, not the outside world. A paused worker could still send a request after losing its lease. At-most-once therefore depends on the provider honouring the idempotency key. A provider with neither idempotency keys nor lookup would need manual handling of every unknown result.

### Refund policy (Go, using data from the order service, never from the model)

| Check | Rule |
|---|---|
| Ownership | The order belongs to this tenant and to the customer the run is for |
| Eligibility | 30–59 min late: up to 25% of the order. 60 min or more: up to 50%. Missing item: that item's price. Earlier refunds for the same reason count, so one delay is compensated once |
| Order ceiling | All refunds on the order, including those in flight, ≤ amount paid |
| Hard cap | ₹2,000 per refund, whoever approves |
| Approval | Needed when the order's **cumulative** refunds exceed ₹500, so two ₹400 refunds cannot avoid it |

The percentages are my placeholders and live in config. The demo uses a ₹1,400 order that is 90 minutes late, which gives exactly ₹700.

### Approval

The row binds tenant, run, tool call, tool name, SHA-256 of the canonical arguments, required role, requester and expiry (default 24 h). The reviewer sends back the `args_hash` they were shown, so they cannot approve something that changed on screen. The decision is one conditional `UPDATE` that checks status, hash, role, expiry and that the reviewer is not the requester.

Before the refund, transaction A checks everything again and changes APPROVED to CONSUMED. If the policy result has changed since approval, the approval is not used. A rejection or expiry returns to the model as a tool error with the reason.

## 7. Agent loop

1. **Plan** (one model call): a graph of at most 8 steps. Go checks that the tools exist and are permitted, that there are no cycles and that the graph fits the limits. An invalid plan gets one correction attempt, then a fixed default plan.
2. **Gather:** plan steps for read-only tools with known arguments run in dependency order, up to 4 in parallel. Each parallel group is one commit.
3. **Act:** the model proposes one action: a tool call or a final answer. Side-effecting arguments are always decided here, after the facts are known, and never in the plan.
4. **Check termination** in Go after every commit.

**Context is rebuilt for every call** from the checkpoint, as one fresh request. Model transcripts are not replayed. This keeps resume simple, bounds the prompt, and avoids sending back edited earlier turns, which the current Anthropic documentation says can be rejected when they contain thinking blocks. The stable prefix (system text and tool definitions) can still be cached.

| Section | Token budget | If too large |
|---|---|---|
| System rules and permissions | 1,500 | Fixed; checked by a test |
| Tool definitions (only permitted ones) | 1,200 | Fixed; checked by a test |
| Customer message, marked as untrusted | 800 | Rejected at submission |
| Plan and progress | 500 | Finished steps shortened |
| Tool results, marked as untrusted | 3,000 | Newest kept, older truncated |
| Reserved for output | 2,000 | Passed as the output limit |

### Limits (R6)

| Limit | Default | Enforcement |
|---|---|---|
| Model steps | 15 | Counter in the step commit |
| Tokens | 60,000 | Reserved before each call |
| Cost | $0.50 | Reserved before each call, from a price table in config |
| Active time | 5 min | Context deadline; excludes waiting for approval |
| Total age | 48 h | Scheduler |
| Failed steps in a row | 3 | Counter |

**Real provider.** It is used only if `AGENTPLATFORM_LLM__PROVIDER=anthropic` and `ANTHROPIC_API_KEY` are both set. A refusal counts as a failed step. The API's automatic fallback to another model is not used, because that model's price is not covered by the reservation. Claude Opus 5.6 requires 30-day data retention at Anthropic.

**Lost replies.** Only calls that the provider rejected before starting (429 and 5xx) are repeated within a step. After a timeout or a crash the call may have been billed, so its whole reservation counts as used. It gets its own `llm_calls` row with purpose `lost`, so the records of a run add up to its usage.

**Reserve, then spend.** Before a call, the worst case (counted input plus the output limit) must fit in what remains; the output limit is reduced to fit, or the run stops. The reservation is saved in the *previous* step's commit, so it costs no extra write. If a worker dies during a call, the reservation is counted as spent, so repeated crashes cannot hide usage.

Known gap: a provider's input token count is an estimate, so a 10% margin is added for the real provider. The fake provider counts exactly.

## 8. Data model

IDs are UUIDv7. Times are `timestamptz` in UTC. Refund amounts are integer paise. Model cost is integer **nano-USD**, because one cached input token costs a fraction of a paisa and is billed in dollars.

| Table | Key | Main columns | Indexes | Retention |
|---|---|---|---|---|
| `tenants` | `id` | name, limits | | Permanent |
| `executions` | `id` | tenant_id, user_id, state, version, task, limits, usage, reservation, lease_owner, lease_token, lease_expires_at, cancel_requested, last_event_seq, traceparent, result, error_code | (tenant, created_at desc, id); (tenant, user, created_at desc, id); partial on `state` for active runs | 90 days |
| `idempotency_keys` | (tenant, user, key) | request_hash, execution_id | expires_at | 7 days |
| `execution_steps` | (execution_id, seq) | kind, state, attempt, timings | | With the run |
| `checkpoints` | (execution_id, seq, created_at) | plan, completed steps, results; max 64 KB | | Daily partitions, 7 days |
| `execution_events` | (execution_id, seq, created_at) | type, data | | Daily partitions, 30 days |
| `tool_calls` | `id` | execution_id, tool, args, args_hash, state, result, provider_ref, order_id, amount_paise | (execution_id); (tenant, order_id) for refunds; partial on open states | 90 days; refunds 1 year |
| `approvals` | `id` | tool_call_id (unique), args_hash, required_role, requested_by, decided_by, state, expires_at | (tenant, state, created_at, id); partial on `expires_at` for REQUESTED | 1 year |
| `llm_calls` | `id` | execution_id, model, tokens, cost, latency | (execution_id) | 90 days |
| `outbox` | `id` | kind, payload, available_at | (available_at, id) | Deleted after publishing |
| `tenant_usage` | tenant | active runs and cost of the day, refreshed every 2 s | | One row per tenant |
| `usage_hourly` | (tenant, hour) | model calls, tokens, cost, counted from `llm_calls` | | Kept |

Notes:

- `lease_expires_at` is deliberately **not** indexed. Renewals can then be heap-only updates, and the reaper scans only the small partial index of active runs (about 2,000 rows).
- `executions` is not partitioned: 90 days is 13.5 M rows, which ordinary indexes handle. Events and checkpoints are partitioned because dropping a partition is far cheaper than deleting millions of rows.
- Checkpoint retention (7 days) must stay longer than the maximum run age (48 h). A config check enforces it.
- PostgreSQL cannot enforce unique (execution_id, seq) across date partitions. The sequence is allocated from the locked `executions` row, so duplicates cannot arise.

**Tenant isolation.** Every query filters by tenant. As a second barrier, row-level security compares `tenant_id` with a setting made by `SET LOCAL` at the start of each transaction; if it is missing, no rows match. `api` and `worker` connect as a role that does not own the tables and cannot bypass the policies. `scheduler` works across tenants, so it has a separate role with access only to the tables it needs.

## 9. API and event contracts

All paths start with `/api/v1`. Tenant and user come from the verified token. Another tenant's resource returns the same 404 as one that does not exist.

| Method and path | Role | Result |
|---|---|---|
| `POST /executions` with `Idempotency-Key` | customer, support_agent | 202; the same response for a repeat; 409 if the body differs |
| `GET /executions?state=&cursor=&limit=` | any | Keyset page. Customers see only their own runs |
| `GET /executions/{id}` | owner, support, operator | State, version, plan progress, usage, cost, result |
| `GET /executions/{id}/events` | same | SSE; supports `Last-Event-ID` |
| `POST /executions/{id}/cancel` | owner, operator | 202 |
| `POST /executions/{id}/pause` and `/resume` | operator | 202 |
| `GET /approvals?state=` and `GET /approvals/{id}` | support_lead | Proposed action, arguments, hash, evidence, expiry |
| `POST /approvals/{id}/decision` | support_lead | 200; 403 for the requester; 409 if decided, expired or changed |
| `GET /usage` | operator | Quotas, active runs, cost of the day and usage per hour of the own tenant |

Outside `/api/v1`: `/healthz` (process only), `/readyz` (PostgreSQL required; Redis reported but not required), `/metrics` (separate internal port), `/docs`.

```json
POST /api/v1/executions
{ "agent": "support-resolution",
  "input": { "order_id": "ord_1001", "message": "My order came 90 minutes late" },
  "limits": { "max_steps": 10 } }

202 { "execution_id": "0197...", "state": "QUEUED" }
```

`limits` can only lower the tenant's limits. Request bodies are capped at 16 KB.

**Errors** keep the boilerplate's shape (`code`, `message`, `status`, `errors`). Added codes: `IDEMPOTENCY_CONFLICT`, `APPROVAL_EXPIRED`, `APPROVAL_ALREADY_DECIDED`, `APPROVAL_ARGS_MISMATCH`, `SELF_APPROVAL_FORBIDDEN`, `QUOTA_EXCEEDED`, `RATE_LIMITED`.

**Events** have a per-run `seq`, used as the SSE `id`:

```
id: 7
event: approval.requested
data: {"execution_id":"0197...","seq":7,"at":"2026-12-28T15:04:05Z","data":{"approval_id":"...","tool":"issue_refund","amount_paise":70000}}
```

Types: `execution.queued`, `.started`, `.recovered`, `.paused`, `.completed`, `.failed`, `.cancelled`, `.timed_out`; `plan.created`; `step.completed`, `.failed`; `tool.denied`, `.dispatched`, `.succeeded`, `.failed`, `.unknown`; `approval.requested`, `.decided`, `.expired`.

The stream reads events from PostgreSQL. Redis only signals that something is new, and a 1-second poll covers a lost signal. Each write sets its own deadline, so the server's `WriteTimeout` does not cut the stream, and a client that stops reading is disconnected.

## 10. Failure table

| What breaks | Detected by | What the system does | What the user sees |
|---|---|---|---|
| Worker crashes | Lease expires in 15 s | Requeue; next worker resumes from the checkpoint | A pause of up to about 18 s |
| Worker freezes, then wakes | Its commit matches 0 rows | Commit rejected, worker drops the run | Nothing |
| Worker freezes inside a transaction | Idle for 10 s | PostgreSQL ends the transaction and frees its locks, so the run can be recovered | A pause of up to about 18 s |
| Crash around a refund | Open operation on resume | Look up by key, then record or resend with the same key | One refund |
| Refund outcome cannot be found | Lookup retries exhausted | FAILED, alert, background checks continue | "We are checking this" |
| Redis down | Failed publish or ping | Outbox rows wait; submissions still succeed; limiter falls back to a stricter per-process limit | Runs start late |
| Redis loses its data | Run QUEUED > 10 s | Dispatch again | A short delay |
| PostgreSQL down | Failed ping or query | `/readyz` fails; API returns 503; workers retry with backoff until their leases lapse | 503, then normal resume |
| Duplicate or reordered message | Claim matches 0 rows | Acknowledge and ignore | Nothing |
| Model timeout, 429 or 5xx | Typed provider error | Up to 3 attempts, backoff with jitter, honour `Retry-After` | Slower run |
| Model returns invalid output | Schema check | Structured error to the model; 3 failures in a row end the run | Failed run with a reason |
| Model loops | Step, token, cost or time limit | Stop in Go | Failed or timed-out run |
| Prompt injection asks for ₹5,000 | Refund policy | Denied and recorded; nothing sent | Normal reply |
| Read-only tool fails | Timeout or error | Up to 3 attempts, then an error result to the model | Less complete answer |
| Approval not decided | Scheduler | EXPIRED; the model is told | Told that no refund was made |
| Cancel during a refund | Flag plus open operation | Settle the refund first, then cancel | Cancelled, with the refund shown |
| Tenant over quota | Usage rollup | 429 `QUOTA_EXCEEDED` | A clear error |
| Scheduler down | No heartbeat metric | The second instance continues; otherwise runs wait and an alert fires | Delay |

## 11. Trust boundaries and threats

Untrusted: HTTP input, model output, tool results, order notes, Redis messages. Trusted: verified identity, Go policy code, PostgreSQL.

| Threat | Defence |
|---|---|
| Instructions hidden in a complaint or order note | Marked as data in the prompt. That only helps the model; **the real defence is that Go policy ignores the model's reasoning.** |
| Refunding someone else's order | Ownership checked against the order service using the token's user |
| Splitting refunds to avoid approval | Cumulative threshold per order, under a lock |
| Approving one's own request | Requester check in the decision statement |
| Changing arguments after approval | Hash checked at decision and again before dispatch |
| Reading another tenant's runs | Tenant filter, row-level security, identical 404 |
| Forged development tokens in production | Local issuer refuses to start when the environment is `production` |
| Forged Redis message | It names a run only; tenant and state are checked in PostgreSQL |
| Running up model cost | Per-run reservation, tenant quotas, rate limits |
| Personal data in logs or traces | Messages, prompts and tool results are never logged; only IDs, sizes and hashes |

## 12. Observability

- **Traces:** OpenTelemetry. The trace context is stored on the run, so work before and after a crash or approval belongs to one trace. Local viewer: Jaeger.
- **Metrics:** Prometheus. Submission latency, queue delay, active runs by state, step and run duration, recoveries and time from the end of a lease to the requeue, fencing rejections, tool calls by result, unresolved operations, approval wait and expiry, tokens and cost, outbox age, pool use. Tenant and run IDs are not metric labels, to bound the number of series; per-tenant figures come from PostgreSQL.
- **Logs:** zerolog with `trace_id`, `tenant_id` and `execution_id`.
- **Audit:** the events, tool call and approval tables are the audit record.
- **Alerts:** oldest outbox row > 30 s, any unresolved operation > 5 min, recoveries rising, queue delay p99 > 10 s, scheduler heartbeat missing.

## 13. Main decisions

| # | Decision | Rejected alternative | Reason |
|---|---|---|---|
| D1 | Build a small durable runner | Temporal | Temporal would replace most of milestone 2 and is what I would evaluate first for a company. Here the runner is the thing to be built and proved. Refund safety and policy would be needed either way. |
| D2 | Leases and fencing in PostgreSQL | Leases in Redis, as diagram 3 draws | The check must be atomic with the commit. Redis can also lose a lease on failover. |
| D3 | Asynq as a wake-up signal, PostgreSQL as the queue of record | PostgreSQL only with `SKIP LOCKED` | Keeps the boilerplate's Asynq and spreads work without every worker polling. Cost: an outbox and one more moving part. PostgreSQL only would also work at this scale. |
| D4 | A worker keeps a run until it blocks | One message per step | 6× fewer messages and no queue wait between steps. Cost: long runs hold a slot, which the time limit bounds. |
| D5 | Rebuild context for each call | Replay the transcript | See section 7. Cost: less prompt caching. |
| D6 | Go computes the refund ceiling | Trust the model to apply the policy text | Injection must not be able to move money. |
| D7 | Reserve tokens and cost before a call | Check after the call | Checking afterwards allows an overrun. |
| D8 | Tenant quotas from a rollup refreshed every 2 s | An exact counter row per tenant | One large tenant would make that row a bottleneck. Cost: a tenant can overshoot by about 2 s of submissions. Per-run limits stay exact. |
| D9 | Rate limiter falls back to a stricter local limit when Redis is down | Reject everything, or allow everything | Keeps the service up without removing protection. |
| D10 | Stay on Echo v4 | Echo v5 | The boilerplate targets v4, and v4 is still being released (v4.16.6, November 2026). |
| D11 | One binary with modes | Several binaries | One image and one version to deploy; modes still scale separately. |
| D12 | Fake services keep state in memory, in their own process | Their own database | They must outlive a killed worker, not a full restart. |

## 14. Diagram coverage

Diagrams by Akshay Shinde (@ConsciousRide). The images are not redistributed in this repository.

| Diagram and panel | Mark | Reason |
|---|---|---|
| **1** A Entry points | Simplify | REST API only; web, mobile, SDK and webhooks are out of scope |
| 1 B API and access layer | Build | CDN, WAF and gateway are described in section 17 only |
| 1 Submission record, "submission ≠ execution" | Build | |
| 1 Execution queue | Build | Outbox and Asynq |
| 1 C Orchestration service | Build | Inside the worker and scheduler, not a separate service |
| 1 D Planning engine | Simplify | One validated graph; see 2 B |
| 1 E Runtime and loop | Build | Provider fallback is skipped: one real provider |
| 1 F Tool infrastructure | Build | Sandbox part skipped |
| 1 G Memory and state | Simplify | Execution state and working memory only; no vector or object store |
| 1 H Human-in-the-loop | Build | API instead of a UI; notification is a fake |
| 1 I Infrastructure and observability | Build | Cron triggers skipped |
| 1 Steps 1–12, final result | Build | Result in PostgreSQL; no webhook or object storage |
| **2** A Task ingestion | Simplify | The request is already structured, so no parser or goal extraction |
| 2 B Planning graph | Simplify | Sequential and parallel read-only steps. No conditional steps; no mid-run plan versions, because the act phase adapts instead |
| 2 C Core loop | Build | Evaluation is part of the next model call, not a separate one |
| 2 D Tool pipeline | Build | |
| 2 E Sandbox | Skip | Another project. All five tools are trusted code; a `ToolExecutor` interface is left for it |
| 2 F Memory architecture | Skip | Another project. A `MemoryRetriever` interface returns nothing here |
| 2 G Context construction | Build | Without conversation history and retrieved memory |
| 2 H Termination | Build | A separate tool-call limit is unnecessary, since each step has at most one action |
| **3** A State machine | Build | Two differences, in section 4 |
| 3 B Checkpoints | Build | Results stored inline, truncated, instead of in object storage |
| 3 C Transactional persistence | Build | Leases in PostgreSQL, not Redis (D2) |
| 3 D Failure recovery | Build | The dead-letter queue is FAILED runs with a reason code, plus an alert |
| 3 E Approval lifecycle | Build | "Request changes" is a rejection with a reason |
| 3 F Multi-agent | Skip | Another project |
| 3 G Trust boundaries | Build | A secret vault is described only |
| 3 H Observability | Build | Jaeger and Grafana instead of a custom trace viewer |

## 15. How each rule is proved

| Rule | Tests |
|---|---|
| R1 | At least 500 seeded crash cases across every step boundary and around the refund call; success means the fake provider's refund count equals the approved count. Also timeout, late arrival and duplicate delivery |
| R2 | Every (from, to) pair checked in Go and against the database trigger; model replies that claim a state change |
| R3 | Pause a worker past its lease, let another take over, then assert that each of its writes is rejected |
| R4 | Every tool with bad schema, missing permission and denied policy; assert that the provider received nothing. Includes the ₹5,000 injection |
| R5 | Double approval, concurrent approvals, changed arguments, expiry, self-approval, wrong role, reuse |
| R6 | A model that never stops and one that reports huge usage; crashes during calls |
| R7 | Every route called with another tenant's token; row-level security tested with the tenant filter removed |
| R8 | Repeats, 50 concurrent identical requests, changed body |

Crashes are injected through a fault-point interface, which makes the 500 cases fast and repeatable. A smaller test kills real worker processes, because an injected crash cannot prove that a real one behaves the same way.

## 16. Milestones

| # | Delivers | Rules proved |
|---|---|---|
| 1 Foundation | Corrected boilerplate, auth, tenants, migrations, submission, status, list, outbox | R7, R8 |
| 2 Durable runner | State machine, leases, fencing, checkpoints, resume, cancel, pause; scripted agent | R2, R3 |
| 3 Agent loop | Provider interface, context builder, planner, limits, read-only tools | R6, and R4 for read-only tools |
| 4 Side effects | Refund and message tools, reconciliation, approvals | R1, R4, R5 |
| 5 Operations | SSE, quotas, traces, metrics, cost, dashboard | |
| 6 Proof | Failure suite, load tests, runbook, README, demo | All, under load and failure |

Each milestone ends with every check passing, a local commit and an updated `docs/PROGRESS.md`.

**Tools.** Only Go must be installed. Task, golangci-lint and govulncheck are pinned and run through Go, tern is used as a library, and k6 runs from its container image. Versions current on 2026-12-28: Go 1.27.5, Echo v4.16.6, pgx v5.14.1, tern v2.4.3, Asynq v0.26.0, go-redis v9.24.1, Testcontainers v0.45.0, OpenTelemetry v1.48.0, Anthropic SDK v2.27.0. Exact pins are settled in milestone 1.

**Local memory plan** (container limits, target under 4 GB): PostgreSQL 1 GB, Redis 256 MB, API 256 MB, two workers at 384 MB, scheduler 128 MB, fakes 128 MB, Jaeger 384 MB, Prometheus 384 MB, Grafana 256 MB: about 3.5 GB. Host ports 18000–18099.

## 17. Production topology

Described, not built. A load balancer with TLS and a WAF sits in front of at least three `api` instances across zones. Workers scale on queue delay, not CPU, because they mostly wait. Two `scheduler` instances run. PostgreSQL has a synchronous standby in another zone, since losing a committed refund record would break R1, and a transaction-mode connection pooler, which `SET LOCAL` supports. Redis has a replica and may lose data safely. Secrets come from a vault. `migrate` runs before each rollout, and migrations stay compatible with the previous version.

"Millions of users" is a design goal that rests on section 2: 3 million orders a day become 6.25 runs/s in the busy hour, designed for 50/s. It has not been demonstrated.

## 18. Boilerplate review

Reviewed `apps/backend` at `ff3656a`. All 12 reported problems are present and will be fixed in milestone 1. I also found:

1. `extractValidationErrors` type-asserts unknown errors to `CustomValidationErrors` and panics on anything else.
2. `Shutdown` returns early if the HTTP server fails to stop, leaving the database and workers open. It never closes the Redis client.
3. The context logger is built before authentication runs, so `user_id` never reaches request logs.
4. The Postgres user name is not escaped in the DSN, and the password is escaped with `QueryEscape`, which turns a space into `+`.
5. `LoadConfig` calls `logger.Fatal`, so its returned error is never used and bad config cannot be tested.
6. A client-supplied `X-Request-ID` is accepted without a length or character limit and written to logs.
7. Unique violations return 400; 409 is correct.
8. The API page loads its script from a CDN without a pinned version.
9. Validation field names are lower-cased Go names, not the JSON names clients send.
10. The test helper waits with fixed sleeps, and its test server has no Redis client.
