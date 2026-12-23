# Progress

| Milestone | State |
|---|---|
| 1 Foundation | Done, 2026-12-29 |
| 2 Durable runner | Not started |
| 3 Agent loop | Not started |
| 4 Side effects and approval | Not started |
| 5 Operations | Not started |
| 6 Proof | Not started |

## Rules

| Rule | Tests | State |
|---|---|---|
| R1 to R6 | | Not started |
| R7 | `TestR7_OtherTenantsRunsLookNonexistent`, `TestR7_RowLevelSecurityWithoutTenantFilter` | Passing for the routes that exist |
| R8 | `TestR8_SameKeyAndBodyReturnsSameRun`, `..._SameKeyDifferentBodyConflicts`, `..._ConcurrentIdenticalRequestsCreateOneRun`, `..._ExpiredKeyStartsANewRun` | Passing |

## Milestone 1

Submission, status, list, authentication, tenant isolation, outbox relay, retention, migrations, health, metrics and logs. Checks run: format, vet, golangci-lint, build, unit and integration tests, race detector, govulncheck, and a manual run of the Compose stack.

Submitted runs wait in the queue: no worker exists yet.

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
