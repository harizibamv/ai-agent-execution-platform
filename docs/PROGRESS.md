# Progress

| Milestone | State |
|---|---|
| 1 Foundation | Done, 2026-12-29 |
| 2 Durable runner | Done, 2026-12-29 |
| 3 Agent loop | Done, 2026-12-29 |
| 4 Side effects and approval | Done, 2026-12-29 |
| 5 Operations | Done, 2026-12-29 |
| 6 Proof | Done, 2026-12-29 |

## Rules

| Rule | Tests | State |
|---|---|---|
| R1 | `TestR1_SeededCrashes`, `TestR1_EveryMessageTwiceAndOutOfOrder`, `TestR1_OneRefundAfterACrashAtEveryPoint`, `..._UnknownOutcomeIsCheckedBeforeEveryRetry`, `..._UnresolvedRefundFailsTheRunAndIsReconciled` | Passing |
| R2 | `TestR2_OnlyListedTransitionsAreAllowed`, `TestR2_DatabaseAllowsTheSameTransitionsAsGo`, `TestR2_CommitRejectsAnIllegalTransition`, `TestR2_ModelRepliesCannotSetTheState` | Passing |
| R3 | `TestR3_ExpiredLeaseCannotWrite`, `TestR3_PausedWorkerWakesUpAndIsRejected`, `TestR3_WorkerPausedAfterTheRefundCannotCommit`, `TestSystemSurvives/R3_frozen_worker` | Passing |
| R4 | `TestR4_ReadOnlyToolsNeedValidAuthorizedArguments`, `..._SideEffectsNeedADispatchedRecord`, `..._BadRefundProposalsReachNoProvider`, `..._InjectedRefundIsBlockedByThePolicy`, `..._ConcurrentRunsShareOneRefundLimit` | Passing |
| R5 | `TestR5_*` in `internal/agent`, `internal/repository` and `internal/router` | Passing |
| R6 | `TestR6_ActiveTimeLimitStopsTheRun`, `..._StepLimitStopsAModelThatNeverFinishes`, `..._TokenAndCostLimitsHoldBeforeEachCall`, `..._ReportedOveruseStopsTheRun`, `..._LostCallsCountWithTheirReservation` | Passing |
| R7 | `TestR7_ForgedMessageCannotClaimAnotherTenantsRun`, `TestR7_OtherTenantsRunsLookNonexistent`, `TestR7_RowLevelSecurityWithoutTenantFilter`, `TestR7_StreamsOfOthersLookNonexistent` | Passing |
| R8 | `TestR8_SameKeyAndBodyReturnsSameRun`, `..._SameKeyDifferentBodyConflicts`, `..._ConcurrentIdenticalRequestsCreateOneRun`, `..._ExpiredKeyStartsANewRun` | Passing |

## Milestone 1

Submission, status, list, authentication, tenant isolation, outbox relay, retention, migrations, health, metrics and logs. Checks run: format, vet, golangci-lint, build, unit and integration tests, race detector, govulncheck, and a manual run of the Compose stack.

### Boilerplate problems from the brief

| # | Problem | Fix | Test |
|---|---|---|---|
| 1 | Shared request object | New object per request | `TestHandleGivesEachRequestItsOwnObject` |
| 2 | Pool settings ignored | Applied | `TestPoolSettingsAreApplied` |
| 3 | SIGTERM not handled | Handled | Manual: `docker compose stop`, exit code 0 |
| 4 | Stores closed before workers | `server.Run` drains first | `TestRunReturnsOnlyAfterWorkHasDrained` |
| 5 | API always starts workers | Separate modes | |
| 6 | Rate limiter in memory, per IP | Redis, per tenant and user, with a stricter local fallback | `ratelimit` package tests |
| 7 | Redis address given as a URL | Rejected at start-up | `TestLoadReturnsErrorsInsteadOfExiting` |
| 8 | Migrations on start-up | `migrate` mode | |
| 9 | Liveness mixed with readiness | `/healthz` and `/readyz` | `TestHealthSeparatesLivenessFromReadiness` |
| 10 | Bind errors could panic | Typed errors | `TestBindAndValidateReturnsTypedErrors` |
| 11 | `WriteTimeout` cuts streams | Every write to a stream has its own deadline | `TestStreamOutlivesTheServerTimeouts` |
| 12 | New Relic only | OpenTelemetry and Prometheus | |

The ten further problems in section 18 of the design are fixed as well.

### Known gaps

- Clerk token verification is tested only from decoded claims onwards, because no Clerk account is used.
- The partition function creates seven days ahead. If the scheduler is down for longer, events go to the default partition.

## Milestone 2

Claims, leases, fencing, checkpoints, recovery, repeated dispatch, cancel, pause, resume, and draining on shutdown. The runner is tested with a scripted agent. The `worker` mode is added in milestone 3, when there is a real agent to run.

Every step is exactly one commit, so a crash means that the step is done again. `TestResumeAfterACrashAtEveryPoint` crashes at each point in turn.

To check the tests themselves, seven guards were removed one at a time in a copy of the code: lease expiry, version and token, renewal of expired leases, the state trigger, the claim's state check, the recovery limit, and draining. A test failed each time.

Changes to the design:

- Steps write no outbox row for event notification. Milestone 5 sends the hint to Redis directly, because a lost hint only delays a stream by one second.
- Waits between repeated dispatches double from 10 s, so runs that wait for a free worker do not flood the queue.
- Migration 002 cannot be reversed.

Known problem: integration tests had connection timeouts when they ran while Go was compiling on this laptop. The test task now compiles first; the suite then passed three times in a row.

## Milestone 3

Plan, gather and act; read-only tools with schema and authorization checks; the fake model and the Anthropic client; usage records and reservations; the `worker` and `fakes` modes.

- The Anthropic client is tested only against a local stub server. The real API has never been called.
- Its default is off: it needs `AGENTPLATFORM_LLM__PROVIDER=anthropic` and `ANTHROPIC_API_KEY`.
- If the provider reports more usage than it was allowed, the record shows the real number and the run stops before the next call.

Checks run: format, vet, golangci-lint, build, unit and integration tests, race detector, govulncheck. The race detector and the Compose run were done together with milestone 4, on its code.

Known problem: `ExpireLease` in the tests set the expiry to exactly "now", and a test failed when the clock of the Docker VM stepped back (measured: up to 1.7 s, on a fully loaded laptop). The helper now sets it one minute back. Section 5 of the design explains why such a step is safe.

## Milestone 4

Refund and message tools, refund policy in Go, approvals with an API, lookup before every request to a provider, expiry of approvals, and background checks of actions whose outcome is unknown.

Checks run on the final code: format, vet, golangci-lint, build, unit and integration tests with the race detector (15 packages), govulncheck.

Manual run of the Compose stack with two workers and the fake services: a refund of Rs 700 waited for approval; the customer could not decide on it (403); a support lead approved it; a second decision was refused (409); one refund was made. A second run for the same order was approved as well, and the policy denied it. The existing database was migrated from version 1 to 4 without problems.

To check the tests themselves, 16 guards of refunds and approvals were removed one at a time in a copy of the code. At first nothing failed when the agent's comparison of the approved arguments was missing, because the database makes the same check. Each layer now has its own test, and a test fails for all 16.

The tests found one bug: an approval was marked as used even when the policy then denied the refund.

Choices that go beyond the design:

- One delay or missing item is compensated once: earlier refunds for the same reason lower the limit. Otherwise two runs could each refund 50%.
- The proposal, the policy check and the call to the provider are separate steps, so there is one place where refunds are decided.
- The scheduler never declares a missing refund as failed, because its request could still arrive. A person closes such cases.

## Milestone 5

Event stream, tenant quotas, usage per hour with an API for operators, metrics, traces, alerts and a Grafana dashboard.

Checks run: format, vet, golangci-lint, build, govulncheck, all unit and integration tests with the race detector. Each of 9 new guards was removed in turn: 8 made a test fail. The ninth, removing the read deadline of a stream, did nothing because Go already does it, so that line was deleted. The dashboard was opened with live data from 40 runs.

Manual run of the Compose stack: a worker was frozen in the middle of a run. The run was recovered 16 s later, the other worker finished it, and the frozen worker's commit was rejected. All of it is in one trace. The usage records add up to the run's totals, including the lost model call.

Bugs that the tests and the manual run found:

- A stream never sent events whose time was before the run's own. That happens when the clock of the process that writes them is behind. The search now allows a difference of one hour.
- A stream of a run whose events had been deleted never ended.
- The first recovery after a start was missing from the graph and the `WorkersCrash` alert, because the counter did not exist before it. Counters used by alerts now start at zero.
- The `SchedulerSilent` alert fired all the time, because the metric used the label `job`, which Prometheus reserves. A test now forbids reserved labels.
- Traces never reached the collector, since milestone 1: the exporter does not add `/v1/traces` to the configured address.

Changes to the design:

- A model call without an answer gets its own usage record, so that records always add up.
- Quotas are 1,000 active runs and 100 USD a day by default, in the `tenants` table. There is no API to change them.
- Hints to streams come from workers only. After other changes, such as an approval, a stream sees the event at its next look, within one second.
- `usage_hourly` is never cleaned up.

## Milestone 6

Failure suite (`task test:failure`), load tests (`task load:*`), demo (`demo.sh`), CI configuration, runbook and README. The numbers are in `RESULTS.md`.

Checks run on the final code: format, vet, golangci-lint, build, govulncheck, all unit and integration tests, and the failure suite. The demo ran from a clean clone. The runbook's SQL ran on the local database, in a transaction that was rolled back.

The race detector found no data race in any run.

**Tests can fail at random on this laptop.** Now and then a connection through the port forwarding of Docker Desktop hangs for ten seconds or more, and the test that uses it fails with a 503 or a timeout. `TestR8_ConcurrentIdenticalRequestsCreateOneRun` opens many connections, so it hits this most often. Measured with the same test and database: 5 failures in 52 runs from Windows, 6 or more from a Linux container that used the forwarded port, and none in 120 runs from a container that connected to the database directly. The services in Compose connect directly. No test was changed because of this; run a failed one again.

Not run: the CI workflow, because nothing has been pushed.

Found on the way:

- A worker that froze between two statements of a commit kept its row lock, and recovery skips locked rows. Its run could have waited for as long as the worker was frozen. PostgreSQL now ends such a transaction after 10 s, which is shorter than a lease. Test: `TestWorkerFrozenInsideATransactionDoesNotBlockRecovery`.
- `TestSystemSurvives` failed once, because one of its runs ended without a refund. The test expected a refund for every run, but the agent rightly apologizes when a service fails on every retry. The data of that run was gone, so its cause is not proved. The case was reproduced 21 times with more service failures, and no refund was lost. The test now accepts a run without a refund only if a lookup failed and no refund was proposed, and it also compares the provider's payments with the records of every run.
- The demo stopped before its last check when it was run from a clean clone on Windows. Fixed.
- A checkout on Windows changed the line endings, which breaks a test. `.gitattributes` prevents it.
