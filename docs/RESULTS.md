# Measured results

Everything here was measured on 2026-12-29 on one laptop. None of it is an estimate, and none of it says what a production cluster would do. The design targets are in section 2 of `DESIGN.md`.

## Conditions

| | |
|---|---|
| Machine | AMD Ryzen 7 6800H (8 cores, 16 threads), 16 GB RAM, NVMe disk, Windows 11 |
| Docker | Desktop, engine 26.1.1, Compose 2.27.0; a VM with 16 CPUs and 7.4 GB |
| Platform | 1 `api`, 1 `scheduler`, PostgreSQL 16.11 (1 GB limit, durable commits), Redis 7.4.8, no tracing |
| Model | The fake one, which answers after 0.5 s. **No real model was called.** |
| Services | Fakes that take 30 ms and fail for 5% of the requests |
| Dataset | Invented orders, one per run, each 40 minutes late. A run has 10 steps, 4 model calls, 1 refund of Rs 350 and 1 message |
| Load generator | On the same machine, outside Docker. It sends at a fixed rate and counts latency from the moment a request was due |

**Other projects ran on this laptop during the tests.** The reports therefore show the CPU use of all other containers, in cores.

The load tests ran before one late change: PostgreSQL now ends a transaction that is idle for 10 s. The failure suite ran after it.

## Summary

| Question | Target | Measured |
|---|---|---|
| Submission latency at 50/s for 10 minutes | p99 < 200 ms | **p50 7.5 ms, p95 10.6 ms, p99 27.1 ms** |
| Errors in 30,000 submissions | | **0** |
| Queue delay | | p50 0.12 s, p95 0.24 s, p99 0.29 s |
| Run duration | | p50 2.61 s, p95 2.94 s, p99 3.17 s |
| Orders refunded twice, all load tests | 0 | **0** |
| Resume after a killed worker | < 30 s | The slowest of 80 runs took 20.2 s from submission to its end, including the time lost |
| One worker | | Saturates between 50 and 75 runs/s, at about 79 runs/s |
| 1, 2 and 4 workers | | 79, 148 and 204 to 228 runs/s |

## 50 submissions per second for 10 minutes

`task load:steady`: 2 workers, 10 minutes, after a warm-up of 10 s.

```
== 50 submissions/s for 10m0s
submissions by status: map[202:30000]
submission latency:    p50 7.5ms  p95 10.6ms  p99 27.1ms  max 309ms
open runs at the end:  127
queue delay:           p50 0.12 s  p95 0.24 s  p99 0.29 s  max 0.47 s
run duration:          p50 2.61 s  p95 2.94 s  p99 3.17 s  max 3.96 s
runs:                  30000, completed 30000, not completed 0, recovered 0, steps 299941
runs without a refund: 36, of which 36 had a failed service call
refunds since start:   30464 paid, 30464 recorded, 0 orders paid twice
CPU, mean of cores:    api 0.21, fakes 0.25, other projects 0.33, postgres 1.26, redis 0.11, scheduler 0.02, worker 1.22
```

"Refunds since start" includes the 500 runs of the warm-up. In 36 runs a fake service failed for every retry, so the customer got an apology instead of a refund.

## Where one worker saturates

`task load:ramp`: 1 worker, 40 s for each rate.

```
== 25 submissions/s for 40s
submissions by status: map[202:1000]
submission latency:    p50 8.4ms  p95 23.4ms  p99 62.7ms  max 212.2ms
open runs at the end:  67
queue delay:           p50 0.16 s  p95 0.31 s  p99 0.36 s  max 0.38 s
run duration:          p50 2.70 s  p95 3.06 s  p99 3.29 s  max 3.78 s
runs:                  1000, completed 1000, not completed 0, recovered 0, steps 10006
refunds since start:   1200 paid, 1200 recorded, 0 orders paid twice
CPU, mean of cores:    api 0.13, fakes 0.17, other projects 2.22, postgres 0.74, redis 0.07, scheduler 0.02, worker 0.69

== 50 submissions/s for 40s
submissions by status: map[202:2000]
submission latency:    p50 10.6ms  p95 37ms  p99 97ms  max 238.1ms
open runs at the end:  174
queue delay:           p50 0.17 s  p95 0.31 s  p99 0.37 s  max 0.43 s
run duration:          p50 2.83 s  p95 3.32 s  p99 3.57 s  max 3.95 s
runs:                  2000, completed 2000, not completed 0, recovered 0, steps 19985
refunds since start:   3195 paid, 3195 recorded, 0 orders paid twice
CPU, mean of cores:    api 0.21, fakes 0.24, other projects 3.93, postgres 1.32, redis 0.11, scheduler 0.03, worker 1.10

== 75 submissions/s for 40s
submissions by status: map[202:3000]
submission latency:    p50 14.7ms  p95 47.4ms  p99 76.8ms  max 133.6ms
open runs at the end:  861
queue delay:           p50 5.64 s  p95 10.15 s  p99 10.96 s  max 11.22 s
run duration:          p50 9.03 s  p95 13.52 s  p99 13.96 s  max 14.34 s
runs:                  3000, completed 3000, not completed 0, recovered 0, steps 30008
refunds since start:   6194 paid, 6194 recorded, 0 orders paid twice
CPU, mean of cores:    api 0.26, fakes 0.26, other projects 6.58, postgres 1.75, redis 0.13, scheduler 0.03, worker 1.19

== 100 submissions/s for 40s
submissions by status: map[202:4000]
submission latency:    p50 18.8ms  p95 80.2ms  p99 162.9ms  max 525.5ms
open runs at the end:  2197
queue delay:           p50 20.08 s  p95 28.07 s  p99 28.63 s  max 28.76 s
run duration:          p50 23.70 s  p95 30.60 s  p99 31.12 s  max 31.83 s
runs:                  4000, completed 4000, not completed 0, recovered 0, steps 40010
refunds since start:   10192 paid, 10192 recorded, 0 orders paid twice
CPU, mean of cores:    api 0.33, fakes 0.23, other projects 6.96, postgres 1.51, redis 0.14, scheduler 0.05, worker 1.02

== 125 submissions/s for 40s
submissions by status: map[202:5000]
submission latency:    p50 11.1ms  p95 22.6ms  p99 54.2ms  max 108.6ms
open runs at the end:  2110
queue delay:           p50 12.20 s  p95 23.33 s  p99 24.42 s  max 24.66 s
run duration:          p50 14.90 s  p95 25.98 s  p99 26.97 s  max 27.46 s
runs:                  5000, completed 5000, not completed 0, recovered 0, steps 49967
refunds since start:   15183 paid, 15183 recorded, 0 orders paid twice
CPU, mean of cores:    api 0.41, fakes 0.37, other projects 2.97, postgres 2.30, redis 0.18, scheduler 0.04, worker 1.73

== 150 submissions/s for 40s
submissions by status: map[202:6000]
submission latency:    p50 12.1ms  p95 37ms  p99 99.6ms  max 210.7ms
open runs at the end:  3207
queue delay:           p50 20.61 s  p95 38.20 s  p99 39.93 s  max 40.20 s
run duration:          p50 23.23 s  p95 40.92 s  p99 42.61 s  max 43.02 s
runs:                  6000, completed 6000, not completed 0, recovered 0, steps 60002
refunds since start:   21180 paid, 21180 recorded, 0 orders paid twice
CPU, mean of cores:    api 0.46, fakes 0.35, other projects 2.95, postgres 2.43, redis 0.20, scheduler 0.06, worker 1.63
```

At 50/s the queue delay stays below half a second. At 75/s runs begin to queue. The limit is the setting of 200 runs at a time for each worker: 200 divided by 2.6 s is 77 runs/s. The worker used less than two cores then. More slots per worker, or more workers, raise the limit.

The steps at 75/s and 100/s ran while other projects used 7 cores, which made them slower than the later steps at 125/s and 150/s.

## Throughput with 1, 2 and 4 workers

`go run ./internal/testing/load workers -backlog 3000 -counts 4,2,1`, then with `1,2,4`: 3,000 runs wait before the workers start. The first and last tenth are left out. Measured in both orders, because the tables grow during the test.

```
== 4 workers, backlog of 3000 runs
throughput: 227.6 runs/s, 2277 steps/s (2400 runs in 10.5 s)
CPU, mean of cores: api 0.24, fakes 0.61, other projects 0.38, postgres 6.32, redis 0.35, scheduler 0.03, worker 4.48
refunds since start:   2999 paid, 2999 recorded, 0 orders paid twice
== 2 workers, backlog of 3000 runs
throughput: 149.3 runs/s, 1492 steps/s (2400 runs in 16.1 s)
CPU, mean of cores: api 0.21, fakes 0.50, other projects 0.89, postgres 3.49, redis 0.23, scheduler 0.03, worker 2.72
refunds since start:   5994 paid, 5994 recorded, 0 orders paid twice
== 1 workers, backlog of 3000 runs
throughput: 79.4 runs/s, 794 steps/s (2400 runs in 30.2 s)
CPU, mean of cores: api 0.16, fakes 0.33, other projects 0.30, postgres 1.84, redis 0.14, scheduler 0.03, worker 1.70
refunds since start:   8992 paid, 8992 recorded, 0 orders paid twice

== 1 workers, backlog of 3000 runs
throughput: 79.7 runs/s, 796 steps/s (2400 runs in 30.1 s)
CPU, mean of cores: api 0.16, fakes 0.34, other projects 0.29, postgres 1.74, redis 0.15, scheduler 0.03, worker 1.72
refunds since start:   2994 paid, 2994 recorded, 0 orders paid twice
== 2 workers, backlog of 3000 runs
throughput: 147.2 runs/s, 1471 steps/s (2400 runs in 16.3 s)
CPU, mean of cores: api 0.25, fakes 0.60, other projects 0.40, postgres 4.35, redis 0.30, scheduler 0.04, worker 3.47
refunds since start:   5990 paid, 5990 recorded, 0 orders paid twice
== 4 workers, backlog of 3000 runs
throughput: 204.1 runs/s, 2040 steps/s (2400 runs in 11.8 s)
CPU, mean of cores: api 0.21, fakes 0.54, other projects 0.42, postgres 5.66, redis 0.30, scheduler 0.04, worker 4.01
refunds since start:   8985 paid, 8985 recorded, 0 orders paid twice
```

Two workers do 1.9 times the work of one, and four do 2.6 to 2.9 times. With four workers PostgreSQL uses about 6 cores and the workers 4, on a machine with 8, so the machine is the limit. The most expensive statement is the update of the run in each commit. It is the statement that checks the lease, and there is nothing to remove from it.

An earlier measurement gave only 124 runs/s for four workers. It did not repeat, in either order.

## Failure suite

`task test:failure`. It also runs every rule test (`TestR1_` to `TestR8_`); all of them passed.

```
  seed 1: 600 cases, 510 refunds paid, 0 duplicate, 0 lost
  ends: map[refunded after approval:310 refunded without approval:200 rejected, not refunded:90]
   261 crashes: after the refund, before its commit
    27 crashes: after_commit, COMPLETED
   124 crashes: after_commit, RUNNING
    19 crashes: after_commit, WAITING_FOR_APPROVAL
    56 crashes: after_commit, WAITING_FOR_TOOL
   166 crashes: before_commit, RUNNING
    31 crashes: before_commit, WAITING_FOR_TOOL
    67 crashes: claimed, RUNNING
--- PASS: TestR1_SeededCrashes (38.94s)
  60 runs, 90 messages, 360 deliveries, 60 refunds
--- PASS: TestR1_EveryMessageTwiceAndOutOfOrder (3.08s)
--- PASS: TestR3_WorkerPausedAfterTheRefundCannotCommit (0.45s)
  80 runs completed, 62 recovered from a silent worker, 80 with one refund, 0 with an apology because a service was down, slowest run 20.2 s
  40 runs completed, 0 recovered from a silent worker, 39 with one refund, 1 with an apology because a service was down, slowest run 13.5 s
  40 runs completed, 0 recovered from a silent worker, 40 with one refund, 0 with an apology because a service was down, slowest run 13.2 s
  30 runs completed, 15 recovered from a silent worker, 30 with one refund, 0 with an apology because a service was down, slowest run 19.2 s
  30 runs completed, 15 recovered from a silent worker, 30 with one refund, 0 with an apology because a service was down, slowest run 19.2 s
--- PASS: TestSystemSurvives (97.35s)
    --- PASS: TestSystemSurvives/killed_workers (23.96s)
    --- PASS: TestSystemSurvives/killed_redis (13.94s)
    --- PASS: TestSystemSurvives/killed_postgres (13.71s)
    --- PASS: TestSystemSurvives/R3_frozen_worker (20.27s)
```

- **Seeded crashes:** each case takes one run through one to three crashes at random points, with approvals, rejections, lost replies, lost requests and late requests. `FAILURE_SEED` and `FAILURE_CASES` change them.
- **Containers:** workers, Redis and PostgreSQL are killed with SIGKILL while runs are active, and a worker is frozen for longer than its lease. The five lines are: killed workers, killed Redis, killed PostgreSQL, a frozen worker, and the same runs again after it woke up and its writes were rejected.
- **Runs with an apology:** the fake services fail for 5% of the requests. When every retry of a lookup fails, the agent apologizes and never proposes a refund. For each run the suite checks that the provider paid exactly what the platform recorded. It accepts a run without a refund only if a lookup failed and no refund was proposed. With `FAKE_FAILURE_RATE=0.3`, 21 of 190 runs ended this way and the suite passed.
- **Does the suite notice a broken guard?** Two were broken on purpose: a new key for each refund attempt, and commits without the lease check. The seeded crashes failed both times.
