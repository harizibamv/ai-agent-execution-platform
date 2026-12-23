# Progress

| Milestone | State |
|---|---|
| 1 Foundation | Done, 2026-12-29 |
| 2 Durable runner | Done, 2026-12-29 |
| 3 Agent loop | Not started |
| 4 Side effects and approval | Not started |
| 5 Operations | Not started |
| 6 Proof | Not started |

## Rules

| Rule | Tests | State |
|---|---|---|
| R1, R4, R5 | | Not started |
| R2 | `TestR2_OnlyListedTransitionsAreAllowed`, `TestR2_DatabaseAllowsTheSameTransitionsAsGo`, `TestR2_CommitRejectsAnIllegalTransition` | Passing. Model replies are tested in milestone 3 |
| R3 | `TestR3_ExpiredLeaseCannotWrite`, `TestR3_PausedWorkerWakesUpAndIsRejected` | Passing |
| R6 | `TestR6_ActiveTimeLimitStopsTheRun` | Time limit only |
| R7 | `TestR7_ForgedMessageCannotClaimAnotherTenantsRun`, `TestR7_OtherTenantsRunsLookNonexistent`, `TestR7_RowLevelSecurityWithoutTenantFilter` | Passing for the routes that exist |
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
| 11 | `WriteTimeout` cuts streams | Open: streaming arrives in milestone 5 | |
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
