# Architecture Decision Records

One entry per decision, written when it is made. Each answers: problem, options, evidence, choice, trade-off.

- **ADR-001 to 006** are design decisions, defended with reasoning.
- **ADR-007 to 012** are observation-based. They stay **Open** until the experiment has run. Only real measured numbers go in "Data".
- **ADR-013 and up** are decisions made while building.

| ADR | Decision | Status |
|-----|----------|--------|
| 001 | Postgres is source of truth; Kafka only delivers | Accepted |
| 002 | At-least-once delivery + idempotent handlers | Accepted |
| 003 | Three tables: job / job_run / job_attempt | Accepted |
| 004 | Lease with expiry, not a lock held until the job ends | Accepted |
| 005 | Several schedulers polling with SKIP LOCKED, no leader | Accepted |
| 006 | Misfire policy: run once, then skip to next fire time | Accepted |
| 007 | Postgres lease vs Redis lock | Accepted (measured): keep Postgres |
| 008 | Polling interval and batch size | Accepted (measured): drain loop when batch is full; scheduler now 776/s |
| 009 | Lease length and heartbeat interval | Accepted (measured) |
| 010 | One topic vs a topic per priority | Accepted (measured): topic per priority + 2 slots reserved for HIGH |
| 011 | Kafka partitions vs worker count | Accepted (measured) |
| 012 | Default job timeout | Accepted (measured) |
| 013 | `attempt_base` instead of resetting `attempt_count` on requeue | Accepted |
| 014 | Idempotency key stores a request hash; reuse with a different body is 409 | Accepted |
| 015 | Plain JDBC (`NamedParameterJdbcTemplate`), not JPA | Accepted |
| 016 | Kafka message carries only the `runId` | Accepted |
| 017 | Worker: claim on the consumer thread, run on a handler pool, nack when full | Accepted; revised by 021 |
| 018 | Heartbeat doubles as the cancel checkpoint; lost ownership interrupts the handler | Accepted |
| 019 | End-to-end test runs all three Spring apps in one JVM, not Docker images | Accepted |
| 020 | Metrics: fixed-bucket histograms, series pre-registered at 0, SLO as an exact bucket share | Accepted (measured) |
| 021 | Worker waits briefly for a handler slot instead of nacking at once | Accepted (measured; see results) |

---

## Design decisions

### ADR-001: Postgres is the source of truth; Kafka only delivers
- **Context:** job state must survive crashes and be queryable ("all failed jobs of type X").
- **Options:** keep state in Kafka, in Redis, or in Postgres.
- **Reasoning:** state must be queryable, updated in a transaction, and durable. Kafka cannot query or update one message. Redis durability depends on config.
- **Decision:** Postgres holds all job state. Kafka only carries `runId`s to workers. If the two disagree, Postgres wins.
- **Trade-off:** Postgres becomes the bottleneck at very high scale. The dual-write problem (DB commit, then Kafka publish) must be handled: v1 uses a lease on `QUEUED` plus the reaper, v2 a transactional outbox.

### ADR-002: At-least-once delivery with idempotent handlers
- **Context:** a run can reach a worker twice, through Kafka redelivery or a reaper re-queue.
- **Options:** exactly-once vs at-least-once.
- **Reasoning:** exactly-once across a network plus outside side effects (email, API calls) cannot be done in general. So pick a guarantee we can keep and make duplicates harmless.
- **Decision:** at-least-once. Workers claim with a conditional update before work. Handlers get `runId` as an idempotency key and pass it downstream (`HTTP_CALLBACK` sends it as the `Idempotency-Key` header).
- **Trade-off:** every handler author must think about idempotency.

### ADR-003: Three tables: job / job_run / job_attempt
- **Context:** recurring jobs, retries and history all need storing.
- **Options:** one jobs table vs split tables.
- **Reasoning:** with one table, a cron job overwrites its own history and loses earlier retry errors.
- **Decision:** `job` holds what to run, `job_run` holds each fire time, `job_attempt` holds each try.
- **Trade-off:** more rows and joins. Archiving or partitioning keeps the busy table small.

### ADR-004: Lease with expiry, not a lock held until the job ends
- **Context:** only one worker may run a run at a time, and a crashed worker must not block it forever.
- **Options:** lock with no expiry vs lease.
- **Reasoning:** a lock with no expiry stays held forever if the worker crashes. A lease expires on its own, which makes crash recovery possible.
- **Decision:** `lease_owner` + `lease_expires_at`, taken with a conditional update.
- **Trade-off:** a slow but alive worker can lose its lease. So we need the chain *lease → heartbeat → fencing token on every completion write*. Fenced completion is already in `RunRepository.complete` (`WHERE lease_owner = ? AND attempt_count = ?`).
- **Follow-up, "what if the worker is slow, not dead?":** heartbeats keep extending the lease. If it still expires, another worker takes over with a higher `attempt_count`. The slow worker's completion write then matches 0 rows and its result is thrown away.

### ADR-005: Several schedulers polling with SKIP LOCKED, no leader
- **Context:** the scheduler must not be a single point of failure.
- **Options:** one elected leader (ZooKeeper, advisory lock) vs many pollers with `FOR UPDATE SKIP LOCKED`.
- **Reasoning:** no election to build, no failover to handle, and every instance does useful work.
- **Decision:** every instance polls. `SKIP LOCKED` stops two pollers from grabbing the same row.
- **Trade-off:** every instance polls the database. Batch size and a 500 ms interval keep that in check (tuned in ADR-008).

### ADR-006: Misfire policy: run once, then skip to the next fire time
- **Context:** the system was down through several cron fire times.
- **Options:** replay every missed fire vs run once.
- **Reasoning:** after 2 hours down, an every-minute job would fire 120 times at once and could overwhelm downstream systems.
- **Decision:** the overdue run fires once. The next fire time is computed after `max(now, previous fire time)` (`NextRunPlanner`). Resume after a pause also computes from now.
- **Trade-off:** some fire times are skipped on purpose. This is a product decision, so it is stated in the README.

---

## Observation-based decisions (fill in after each experiment)

### ADR-007: Postgres lease vs Redis lock
- **Context:** workers need exclusive ownership of a run.
- **Options:** Postgres conditional update; Redis `SET key worker NX PX 30000`.
- **Experiment:** the same load test (e.g. 100k jobs) with each strategy.
- **Measure:** throughput, p99 claim latency, duplicate executions.
- **How to decide:** keep Postgres unless it misses the target load. Note the load where you would switch.
- **Design note:** Postgres is the source of truth (ADR-001), so every claim must write `RUNNING` to Postgres anyway. A Redis lock therefore cannot replace the Postgres write. It can only come in front of it. So the benchmark measures the lock step alone *and* the full claim.
- **Setup (2026-11-26, laptop, Testcontainers Postgres 16 + Redis 7, `LockBenchmarkTest`):** 20,000 QUEUED runs, each delivered twice in random order (like Kafka redelivery), 24 threads racing. Duplicate = a run claimed more than once. Round 1 was warm-up (cold JIT and Redis connection), so the table shows rounds 2 and 3.

  | Variant | Deliveries/s | p50 claim | p99 claim | Duplicates |
  |---|---|---|---|---|
  | Postgres lease: one conditional `UPDATE` (lock + state) | 10,895 / 11,809 | 1.92 / 1.74 ms | 6.75 / 7.09 ms | 0 / 0 |
  | Redis `SET NX PX` only (lock step alone) | 17,058 / 17,602 | 1.35 / 1.31 ms | 2.69 / 2.58 ms | 0 / 0 |
  | Redis lock + Postgres state write (full Redis design) | 10,739 / 9,051 | 2.05 / 2.32 ms | 5.79 / 7.76 ms | 0 / 0 |
  | Same, with Redis keys wiped every 20 ms ("failover lost the lock") | 5,668 / 5,370 | 3.15 / 3.20 ms | 12.43 / 14.26 ms | 19,915 / 19,935 |

- **Reading it:**
  - The Redis lock *step* is about 55% faster (≈17.3k vs ≈11.4k/s) with a ~2.6× lower p99.
  - The full Redis design is about 13% *slower* than the Postgres lease (≈9.9k vs ≈11.4k/s). It makes two round trips (Redis, then Postgres) where Postgres needs one.
  - Losing the lock let almost every run be claimed twice, because the Redis design has no second guard. The 20 ms wipe is an extreme rate chosen to expose the mechanism, not a realistic failover rate. The point is that the Postgres lease cannot lose its lock separately from its state.
- **Decision:** keep the Postgres lease. Per the rule set in advance: the target is 500 jobs/s, and the Postgres claim handles ~11k/s on a laptop, about 20× headroom.
- **When to switch:** not at any claim rate. Even far above target, Redis + Postgres was slower. Revisit only if job state moves out of Postgres. Then the Redis lock would stand alone, and it would need fencing tokens to be safe.
- **Trade-off:** claim throughput is limited by Postgres writes. Adding a `status = 'QUEUED'` guard to the Redis design would stop the duplicates, but then it is just the Postgres lease plus an extra Redis round trip.
- **Rerun:** `mvn -pl worker test -Dtest=LockBenchmarkTest -Dbenchmark=true -Dsurefire.failIfNoSpecifiedTests=false`

### ADR-008: Polling interval and batch size
- **Experiment:** interval 100 ms / 500 ms / 2 s × batch 50 / 500 / 2000.
- **Measure:** job start delay (`job_start_delay_seconds`), database CPU.
- **How to decide:** the smallest database load that still meets p99 start delay < 2 s.
- **Data (2026-12-07, defaults 500 ms / batch 500, from the ADR-021 load runs, after the worker fix):**
  - At 500 jobs/s: 1.69 polls/s, 282 runs per poll on average, poll 87 ms. Start p99 1.0 s, so the target is met.
  - At 1,000 jobs/s offered: 1.25 polls/s, 451 runs per poll, poll 292 ms. That gives 566 queued/s, the ceiling.
  - Cause: the poller sleeps the full 500 ms after every poll, even one that came back full. The cycle is poll time + 500 ms, so throughput ≈ batch ÷ (poll time + 0.5 s).
  - Poll time grows with the batch (87 ms → 292 ms), most of it waiting for Kafka acks for the whole batch.
  - Workers were not the limit at 1,000/s (0 nacks, slot hold 19 ms).
- **Fix:** when a poll comes back full, poll again at once instead of sleeping. A tick is capped at `scheduler.max-drain-ms` (5 s). Idle load stays at 2 polls/s.
  - Found while building it: all `@Scheduled` tasks (poller, reaper, backlog gauges) shared Spring's default single scheduler thread. A long drain would have stopped crash recovery. Each now has its own thread (`spring.task.scheduling.pool.size: 3`).
  - `DrainLoopTest` checks the loop with a fake clock. A first version using real `sleep` failed on Windows, where `sleep(10)` took far longer than 10 ms.
- **After (2026-12-08, same commands):**

  | Run | Scheduler output | Peak `due` | Peak oldest due | Processed | Start p99 |
  |---|---|---|---|---|---|
  | 1,000/s (972 delivered) | 776 queued/s (was ~566 cap) | 1,033 (was 21,211) | 0.89 s (was 36.8 s) | 537/s (was 589/s) | 53.2 s (was 38.3 s) |
  | 800/s, 5 % HIGH (all 48,001 delivered) | — | 492 (was 13,122) | 0.62 s | 679/s (was 571/s) | NORMAL 12.8 s (was 24.1 s), HIGH 0.88 s (was 1.6 s) |

  - The scheduler is no longer the bottleneck: the backlog waiting for a poll fell 20×. The ADR-010 open question is answered: the NORMAL slowdown at 800/s was this scheduler ceiling. With it gone, NORMAL p99 halved, and throughput went from 571 to 679/s.
  - **At 1,000/s, end-to-end throughput did not improve (537 vs 589/s):** the backlog moved to Kafka (33,343 queued), so the workers are now the limit.
    - Mid-run, workers claimed 325/s with 0 nacks. A slot was held 24 ms (it was 16 ms at 400/s; the laptop CPU was at 66 %, shared by k6, the API, Kafka and Postgres).
    - NORMAL may use only 12 of the 16 slots (ADR-010 reserve), so NORMAL capacity ≈ 12 ÷ 24 ms ≈ 500/s, which matches what was measured.
    - Before this fix, the scheduler's ~589/s ceiling hid that limit.
- **Decision:** keep the drain loop and the 3 scheduler threads; defaults stay 500 ms / batch 500. The interval × batch grid is no longer needed for the 500/s target: the scheduler now delivers 776/s on this laptop and is no longer the bottleneck. Next limit: worker capacity (ADR-011).
- **Trade-off:** under constant overload the poller runs back to back for up to 5 s per tick, so Postgres sees continuous `SKIP LOCKED` batches instead of 2 per second. That is the intended behaviour, but it is more database load while a backlog drains.
- **Trade-off:** _TBD_

### ADR-009: Lease length and heartbeat interval
- **Experiment:** kill a worker mid-job, then shorten the lease.
- **Measure:** time until the job reruns; false takeovers of slow but healthy jobs.
- **How to decide:** a short lease gives faster recovery but more false takeovers and heartbeat writes. Pick the balance.
- **Data (2026-11-26, laptop, Docker Compose, 2 workers, `scripts/chaos-kill-worker.ps1`):** SIGKILL the worker right after it claims a 60 s job. Lease 30 s, heartbeat 10 s, reaper every 5 s. Times use the database clock and are accurate to about 1 s.

  | Kafka `session.timeout.ms` | Kill → reaped | Reaped → rerun | Total, 3 trials |
  |---|---|---|---|
  | 45 s (default) | 30.3 / 30.8 / 32.0 s | 14.0 / 12.7 / 11.9 s | **44.3 / 43.5 / 43.9 s** |
  | 10 s | 29.7 / 29.9 / 32.0 s | 1.0 / 0.1 / 0.7 s | **30.7 / 30.0 / 32.7 s** |

  - **Finding:** the lease was not the first bottleneck. The re-queued message is keyed by `runId`, so it lands on the dead worker's partition. It waits there until Kafka notices the dead consumer (`session.timeout.ms`) and rebalances. Total ≈ kill + 45 s matched the default timeout.
  - All 6 trials: attempt 1 was closed as `LEASE_EXPIRED` and attempt 2 ran on the surviving worker. No duplicate attempts.
- **Decision (part 1):** worker `session.timeout.ms = 10000`, `heartbeat.interval.ms = 3000`. After that, recovery was bounded by the lease itself, about 30–35 s against the target of "< 30 s".
- **Data, part 2 (2026-12-08, `scripts/lease-test.ps1`, 2 workers, reaper every 5 s, Kafka session 10 s):** for each setting:
  - Recovery: 3 SIGKILLs of the worker running a 60 s job, as above.
  - False takeovers: 6 healthy 60 s jobs run while a 30,000-run backlog of 10 ms jobs drains through the same Postgres (the ADR-011 load, about 640 runs/s).
  - Heartbeat gap: from the new `job_heartbeat_gap` histogram, the time between two lease renewals, measured after the UPDATE returns.

  | Lease / heartbeat | Crash → rerun (3 kills) | False takeovers | Gap avg / max | Margin (lease − max gap) | Lease writes per running job |
  |---|---|---|---|---|---|
  | 30 s / 10 s | 30.3 / 31.2 / 33.4 s | 0 of 6 | 10.36 / 11.95 s | 18.05 s | 0.1/s |
  | 20 s / 5 s | 23.8 / 22.8 / 23.6 s | 0 of 6 | 5.00 / 5.04 s | 14.96 s | 0.2/s |
  | 15 s / 5 s | 19.6 / 18.1 / 17.8 s | 0 of 6 | 5.00 / 5.01 s | 9.99 s | 0.2/s |
  | 10 s / 3 s | 11.5 / 11.6 / 13.0 s | 0 of 6 | 3.00 / 3.08 s | 6.92 s | 0.33/s |

  - All 12 kills: attempt 1 `LEASE_EXPIRED`, attempt 2 on the other worker, reaped → rerun 0.1–2.0 s. All 4 × 30,006 runs in the load phase succeeded, with 0 extra attempts and 0 lost heartbeats.
  - Recovery ≈ lease + up to one reaper interval (5 s) + < 1 s, as predicted.
  - The 11.95 s max at 30 s / 10 s: the histogram shows 6 of 30 renewals in the 11–12 s bucket, one per long job, so one ~2 s stall hit all 6 jobs at the same moment. It did not repeat in the other three runs, where load added at most 0.08 s. Cause not proven; it is the largest stall seen, and every setting tested survives it.
- **Decision:** lease **20 s**, heartbeat **5 s** (4 beats per lease).
  - Meets "< 30 s" with room: worst measured recovery 23.8 s, worst case by design 20 + 5 + ~1 = 26 s.
  - Tolerates a stall of about 15 s (3 missed beats) before a healthy job can be taken over. That is about 7× the worst stall we saw.
  - 15 s / 5 s recovers ~5 s faster but halves the stall budget (10 s), which is close to a long GC or a paused VM. 10 s / 3 s leaves only ~7 s and costs 3.3× the writes of the old setting. The few seconds of recovery are not worth that risk.
  - Write cost: 0.2 UPDATEs/s per running job. A worker full of long jobs (8 slots) writes 1.6/s, which is noise next to the ~700 runs/s the DB handles (ADR-011).
- **Trade-off (lease):** twice the heartbeat writes of 30 s / 10 s, and a stall longer than ~15 s now causes a takeover. That is safe, because fencing throws the slow worker's result away, but the job runs twice. Jobs must stay idempotent, as already required.
- **Trade-off (session timeout):** a 10 s session means a worker frozen for more than 10 s (long GC, a paused VM) is dropped from the group and its partitions move. That is safe, because the run's lease and fencing still decide who owns the run. But it causes extra rebalances on a flaky network.

### ADR-010: One topic vs a topic per priority
- **Experiment:** build a low-priority backlog, then submit high-priority jobs.
- **Measure:** p99 start delay of high-priority jobs under each design.
- **How to decide:** split topics only if the single topic delays high-priority jobs badly.
- **Data (2026-12-07, one topic, laptop, `scripts/load-test.ps1 -HighPct 5`, exact first-attempt start delay from Postgres):** priority only acts where the backlog sits.

  | Case | Where the backlog sits | HIGH p50 / p99 | NORMAL p50 / p99 |
  |---|---|---|---|
  | 800/s (777 delivered), 10 ms jobs: scheduler-bound | Postgres (`due` peak 9,598), plus 4,338 already in Kafka | 3.5 s / 9.9 s | 11.3 s / 17.7 s |
  | 250/s (239 delivered), 100 ms jobs: worker-bound (needs ~25 slots, 16 exist) | Kafka (`queued` peak 7,353) | 12.9 s / 63.3 s | 13.7 s / 64.2 s |

  - When the backlog waits in Postgres, the poller's `ORDER BY priority` works: HIGH starts about 3× sooner. It still waits seconds behind whatever was already published.
  - When workers are the bottleneck, the backlog waits in the single FIFO topic. **Priority has no effect there:** HIGH and NORMAL p99 are within 1 s of each other at about 64 s.
  - The worker-bound case is the normal one for real jobs (seconds to minutes long). So one topic fails the test: high-priority jobs are delayed badly.
  - Both runs dropped some submits (API under load on the same laptop). The comparison is within a run, so it still holds.
  - The second run's `due` peak was read over a window that overlapped the first run, so ignore that one number.
- **Proposed (not built yet):** a topic per priority (`jobs.high`, `jobs.normal`, `jobs.low`, chosen by the scheduler from `run.priority`). Plus a reserve: NORMAL/LOW may use at most `slots − 2` handler slots per worker, and HIGH may use all of them. Without the reserve, separate topics alone do not help a worker whose slots are full.
- **After (same day, same commands, one topic per priority + 2 of 8 slots reserved for HIGH):**

  | Case | HIGH p50 / p99 | NORMAL p50 / p99 | Processed |
  |---|---|---|---|
  | 250/s (all 15,001 delivered), 100 ms jobs: worker-bound | **0.36 s / 0.71 s** (was 12.9 s / 63.3 s) | 28.0 s / 61.1 s (was 13.7 s / 64.2 s) | 106/s (was 109/s) |
  | 800/s (794 delivered), 10 ms jobs: scheduler-bound | **0.86 s / 1.60 s** (was 3.5 s / 9.9 s) | 15.8 s / 24.1 s (was 11.3 s / 17.7 s) | 571/s (was 619/s) |

  - Worker-bound, the case that failed: HIGH p99 dropped from 63 s to 0.71 s, about 89× better. Its own topic gets it past the Kafka backlog, and the reserved slots get it past full workers. NORMAL p99 stayed about the same. Throughput stayed about the same (106 vs 109/s), so the 2 reserved slots per worker cost nothing visible at this load.
  - Scheduler-bound: HIGH p99 also went from 9.9 s to 1.6 s, because the part of its wait that used to be in Kafka is gone. **Open:** NORMAL got worse here (p99 17.7 → 24.1 s, processed 619 → 571/s). It is unexplained: the delivered rate also differed (777 vs 794/s), this is one run each, and the load is above the 500/s target where the scheduler is the known bottleneck (ADR-008). Re-check after the ADR-008 fix before drawing a conclusion. **Answered (ADR-008):** after the scheduler fix, the same 800/s run gave NORMAL p99 12.8 s and 679/s processed, so the slowdown was the scheduler ceiling, not the topic split.
  - **Cost of the reserve, now visible:** in an all-NORMAL run at 1,000/s, NORMAL could use only 12 of 16 slots, which capped it at about 500/s on this laptop (ADR-008 data). The reserve is the price of HIGH p99 < 1 s. It leaves 25 % of slots idle when there is no HIGH work.
- **Decision:** one topic per priority, plus a HIGH reserve of `worker.high-reserve` (2) of `worker.handler-threads` (8) slots, enforced by `HandlerSlots` (two semaphores). The scheduler picks the topic from `run.priority`. Each topic has its own listener and consumer threads (`worker.consumers.high/normal/low` = 2/3/1). Runs still in the old `jobs` topic at deploy time need no migration: their QUEUED lease expires, and the reaper sends them back through the new topics.
- **Trade-off:** more topics and listener containers. The reserve leaves up to 2 slots per worker idle when there is no HIGH work. Strict priority could starve LOW under constant HIGH load; the reserve caps that, because NORMAL/LOW keep `slots − 2`.

### ADR-011: Kafka partitions vs worker count
- **Experiment:** scale workers from 1 to 6 (`scripts/drain-test.ps1`). Each run inserts a backlog of 30,000 due runs of 10 ms in one SQL statement (no API or k6), then times the drain. 12 partitions per topic, 3 NORMAL consumers per worker, 8 handler slots per worker. Everything runs on one laptop.
- **Measure:** throughput = runs ÷ drain time (exact, from Postgres). Per-run averages from Prometheus. Idle consumers from `kafka-consumer-groups --describe --members`.
- **How to decide:** find where throughput stops growing, and whether partitions or the database is the limit.
- **Data (2026-12-08):**

  | Workers | Throughput | Per worker | Slot hold avg | Claim avg | Scheduler poll avg | Peak host CPU | Consumers (0 partitions) |
  |---|---|---|---|---|---|---|---|
  | 1 | 327 runs/s | 327 | 14.9 ms | 1.38 ms | 6.89 ms | 44 % | 6 (0) |
  | 2 | 636 runs/s | 318 | 15.98 ms | 2.04 ms | 105 ms | 50 % | 12 (0) |
  | 3 | 724 runs/s | 241 | 19.82 ms | 3.66 ms | 223 ms | 62 % | 18 (0) |
  | 4 | 679 runs/s | 170 | 20.83 ms | 3.83 ms | 500 ms | 63 % | 24 (0) |
  | 6 | 763 runs/s | 127 | 30.79 ms | 7.97 ms | 324 ms | 75 % | 36 (6) |

  - Every run: 30,000 of 30,000 succeeded, 0 extra attempts. Nacks ≈ 0.
  - The script's "scheduler queued/s" read the same 545.45 in every run. That is a 1-minute rate window over a ~40–90 s burst, not a real rate, so it is left out.
- **Result:**
  - 1 → 2 workers is close to linear (327 → 636). From 3 workers throughput stays flat at ~680–760 runs/s.
  - The per-run cost rises with worker count: slot hold goes from 14.9 to 30.8 ms for the same 10 ms job, and claim goes from 1.4 to 8.0 ms. Scheduler poll time rises as well. All workers share one resource, so it is the limit: the one Postgres, on one laptop CPU.
  - Partitions are not the limit yet. At 6 workers, 18 NORMAL consumers share 12 partitions, so 6 consumers sit idle, but throughput was already flat before that point.
- **Decision:**
  - Keep 12 partitions per topic and the default of 2 workers in compose.
  - Scale-out rule: workers × NORMAL consumers ≤ 12. With 3 consumers per worker, that is at most 4 workers before consumers sit idle. Past that, raise partitions first (partitions can be added but not removed).
  - The next limit is the database round trips per run (claim, start attempt, heartbeat, finish), not Kafka.
- **Trade-off:** more partitions cost little now but fix the max useful consumer count for good. On this one host, more workers add DB contention, not throughput. A real cluster with Postgres on its own host would move the plateau. Those numbers are not measured here, so this ADR does not claim them.

### ADR-012: Default job timeout
- **Experiment:** run real job types and read p99 duration in Grafana.
- **Measure:** p99 `job_attempt_duration_seconds` per job type.
- **How to decide:** set the timeout to a few times p99, not a guess. The current default of 300 s is a placeholder.
- **Data (2026-12-08, `scripts/timeout-test.ps1`, 2 workers):** durations are exact, from `job_attempt`. HTTP_CALLBACK calls a local go-httpbin container, never the internet.

  | Case | Job timeout | Outcome | n | p50 | p99 | max |
  |---|---|---|---|---|---|---|
  | HTTP_CALLBACK → 200 | 300 s | SUCCEEDED | 300 | 0.005 s | 0.025 s | 0.138 s |
  | SEND_EMAIL (stub: 100 ms sleep) | 300 s | SUCCEEDED | 300 | 0.105 s | 0.298 s | 0.307 s |
  | GENERATE_REPORT, 100 ms | 300 s | SUCCEEDED | 300 | 0.103 s | 0.109 s | 0.115 s |
  | HTTP_CALLBACK, server hangs 60 s | 300 s | FAILED `HttpTimeoutException` | 3 | 30.007 s | | 30.008 s |
  | HTTP_CALLBACK, connection refused | 300 s | FAILED `ConnectException` | 3 | 0.012 s | | 0.014 s |
  | HTTP_CALLBACK → 503 | 300 s | FAILED (retryable) | 3 | 0.005 s | | 0.006 s |
  | GENERATE_REPORT hangs | 10 s | TIMED_OUT | 3 | 10.004 s | | 10.007 s |
  | GENERATE_REPORT hangs | 20 s | TIMED_OUT | 3 | 20.003 s | | 20.007 s |

  - The job timeout fires within 7 ms of its value, and the slot is freed (`worker_handler_slots_busy` 0 afterwards).
  - For HTTP_CALLBACK the handler's own 30 s request timeout always wins, so the 300 s job timeout was dead config for it. A hung server costs 30 s, not 300 s.
  - All earlier load-test history (793,426 successful GENERATE_REPORT attempts) agrees: 10 ms jobs p99 28.9 ms. It has 14 attempts of 10 ms jobs that "took" 660–1,901 s. All are from the runs the laptop froze in Modern Standby (ADR-021, load-250-125136). The VM was suspended, so the wall-clock time grew while the JVM's monotonic clock did not. They are not job times and are excluded.
  - **Limit of this data:** SEND_EMAIL and GENERATE_REPORT are stubs (their time is a sleep), so their p99 is platform overhead (~5–200 ms under load), not a real provider or a real report. Only HTTP_CALLBACK does real I/O.
- **Decision:** a per-type default instead of one global number: `JobHandler.defaultTimeoutSeconds()`, used when a submit has no `timeoutSeconds`. An explicit value always wins.
  - HTTP_CALLBACK **60 s**: the handler bounds itself at connect 5 s + request 30 s = 35 s. 60 s keeps the clearer `HttpTimeoutException` firing first; the job timeout is only a backstop for a handler bug.
  - SEND_EMAIL **60 s**: one provider call, the same class as a callback. 200× the measured p99, generous for a real provider.
  - GENERATE_REPORT **300 s** (interface default, unchanged): its length is set by the caller, and there is no real report to measure. Callers who know their report length should pass `timeoutSeconds`.
- **Trade-off:** a hung job holds a handler slot (1 of 8 per worker, ADR-010) until the timeout fires. Lowering callbacks/emails from 300 s to 60 s cuts that loss 5×. A slow-but-legal provider call over 60 s would now be TIMED_OUT and retried. With idempotency keys that is safe, but it is wasted work, so a type with longer calls should override the default. The report default stays a placeholder until there is a real report handler to measure.

---

## Decisions made while building

### ADR-013: `attempt_base` instead of resetting `attempt_count` on requeue
- **Context:** the design says a manual requeue of a DEAD run resets its attempts.
- **Options:** set `attempt_count = 0`; or keep the count and record where the new budget starts.
- **Reasoning:** `attempt_count` is the fencing token, and it is also `job_attempt.attempt_no` (`UNIQUE(run_id, attempt_no)`). Resetting it would let a stale worker from before the requeue pass the fencing check. It would also collide with existing attempt rows.
- **Decision:** add `job_run.attempt_base`. Requeue sets `attempt_base = attempt_count`. Retries are allowed while `attempt_count - attempt_base <= max_retries`.
- **Trade-off:** one extra column, and the retry rule is a little less obvious. Attempt history stays whole and fencing stays correct.

### ADR-014: Idempotency key stores a request hash
- **Context:** a client retries `POST /jobs` with the same `Idempotency-Key`.
- **Options:** return the original job no matter what; or compare bodies.
- **Reasoning:** the same key with a different body is a client bug. Silently returning the old job hides it.
- **Decision:** store a SHA-256 of the request in `job.request_hash`. Same key + same body returns 200 with the original job. Same key + different body returns 409 `IDEMPOTENCY_KEY_REUSED`. Concurrent duplicates are settled by `ON CONFLICT (idempotency_key) DO NOTHING`.
- **Trade-off:** JSON key order changes the hash, so a client that re-serializes in a different order gets a 409. That is acceptable for v1.

### ADR-015: Plain JDBC, not JPA
- **Context:** the hot paths are `UPDATE ... WHERE id IN (SELECT ... FOR UPDATE SKIP LOCKED) RETURNING *`, conditional fenced updates, and `ON CONFLICT DO NOTHING`.
- **Options:** Spring Data JPA / Hibernate vs `NamedParameterJdbcTemplate`.
- **Reasoning:** the correctness of the system lives in those exact SQL statements, and the rows-affected count is the signal ("0 rows = fenced off"). An ORM hides both.
- **Decision:** hand-written SQL in `common/repo`.
- **Trade-off:** more boilerplate (row mappers, dynamic filter SQL). No lazy loading or dirty checking, which we do not want here anyway.

### ADR-016: Kafka message carries only the `runId`
- **Context:** the scheduler publishes each queued run for workers.
- **Options:** send the full job (type, payload, attempt) in the message; or send only `runId`.
- **Reasoning:** a full message is a second copy of the state that can go stale. Between publish and consume, the job may be cancelled or the run re-queued by the reaper. The worker must re-read Postgres to claim the run anyway (ADR-001, ADR-002), so extra fields add nothing but drift.
- **Decision:** key = value = `runId`. Keying by `runId` spreads runs evenly over the 12 partitions.
- **Trade-off:** one extra Postgres read per run on the worker. If that read ever shows up as the bottleneck (ADR-011), revisit by adding immutable fields (type, payload) to the message.

### ADR-017: Worker claims on the consumer thread, runs on a handler pool, nacks when full
- **Context:** jobs can run for minutes (timeout up to 24 h). A Kafka consumer that stops calling `poll()` for longer than `max.poll.interval.ms` (5 min) is kicked from the group, and that triggers a rebalance storm.
- **Options:** (a) run the handler on the consumer thread; (b) hand off to a pool and block when the pool is full; (c) hand off to a pool and `nack` the record when the pool is full.
- **Reasoning:** (a) and (b) both stop polling while long jobs run. With (c) the consumer thread only does fast work (claim + offset commit), so it never stalls. When all handler threads are busy, it claims nothing and `nack`s. Kafka redelivers that record about 200 ms later, and Postgres state never changes.
- **Decision:** (c). Order per message: free slot? → claim (`QUEUED → RUNNING`) → commit offset → run on the pool. The offset is committed only after the claim. If the worker crashes before the claim, the message is redelivered. If it crashes after, the run's lease expires.
- **Trade-off:** a full worker keeps re-reading the same records, which is wasted polls but no wrong state. In-flight runs no longer pin a partition, so one instance can run more jobs than it has partitions. Handler-thread count vs consumer count is tuned in ADR-011.
- **Observed (2026-11-22, laptop, Docker Compose, 2 workers × 8 handler threads, 101 jobs of 200 ms submitted at once):**
  - With Spring Kafka's default `poll-timeout` of 5 s, attempts started in waves of 16 exactly 5 s apart. All 101 took about 30 s, and the last job's start delay was 35 s. Cause: after a `nack`, the paused consumer only resumes when `poll()` returns, and `poll()` waits its full timeout.
  - With `spring.kafka.listener.poll-timeout: 200ms`, all 101 started within about 3 s of submit (warm workers). Max start delay was 2.1 s, which is just the queue for 16 slots during the burst.
  - Lesson: a `nack`-when-full design needs a short poll timeout. The cost is more empty polls while idle.
- **Revised by ADR-021:** under load, nacking at once capped throughput at about 100 jobs/s. The worker now waits up to 2 s for a slot before nacking.
  - Also seen (again on 2026-11-23: cold p50 6.9 s / p99 10 s, then warm p50 0.82 s / p99 2.26 s): right after the workers restart, the first jobs waited about 11 s. That was the consumer group rebalance, not steady-state behaviour. It matters for ADR-009 (recovery time) and for rolling deploys.

### ADR-018: Heartbeat doubles as the cancel checkpoint
- **Context:** a lease (ADR-004) must stay alive while a long job runs, and FR-4 says a cancelled running job must stop "at the next checkpoint".
- **Options:** (a) a separate scheduled heartbeat thread per worker that extends every lease it holds; (b) the thread already waiting on the handler wakes every heartbeat interval and extends this run's lease; (c) handlers poll an `isCancelled()` flag themselves.
- **Reasoning:** (b) needs no shared registry of in-flight runs, and it reuses the fenced `WHERE lease_owner = ? AND attempt_count = ?`. When that update matches 0 rows, the run is no longer ours: it was cancelled (cancel clears the owner) or the lease was taken over. One query answers both "keep alive" and "should I stop?". (c) relies on every handler author remembering to check.
- **Decision:** `RunExecutor` waits on the handler in heartbeat-sized slices. After each slice it either times out (`TIMED_OUT`), extends the lease, or interrupts the handler and records `ABANDONED`. A DB error during a heartbeat counts as "still ours" and is retried next beat. With the 20 s lease / 5 s beat chosen in ADR-009, three missed beats are survivable.
- **Trade-off:** stopping relies on the handler responding to interrupts. Blocking I/O that ignores interrupts keeps running, but its result is still discarded by the fenced completion. Cancel latency is up to one heartbeat interval (10 s). The lease and heartbeat values are tuned in ADR-009.
- **Verified:** with a 2 s lease and 300 ms beat, a 4 s job kept its lease (`lease_expires_at` moved forward) and succeeded with 1 attempt. Cancelling a running 30 s job recorded `ABANDONED` within 3 s (`JobApiTest`).

### ADR-019: End-to-end test runs all three Spring apps in one JVM
- **Context:** each module's tests fake its neighbours: api tests use the in-process local worker, scheduler tests read Kafka directly, worker tests publish by hand. Nothing checked that api → scheduler → Kafka → worker actually fit together.
- **Options:** (a) build the three Docker images and drive them with Testcontainers / Compose; (b) start the three Spring Boot apps in the test JVM against Testcontainers Postgres + Kafka.
- **Reasoning:** (a) is closest to production, but every run rebuilds images (minutes) and failures are hard to debug. (b) runs the real application classes and config in seconds. The remaining gap (Dockerfile, compose wiring) is already covered by `scripts/smoke-test.ps1`.
- **Decision:** (b), in a test-only `e2e` module. It covers one-shot success, a retry through the scheduler, and 50 jobs with exactly one attempt each. It asserts that the attempt's `workerId` is the worker app's, so the API cannot pass the test by running the job itself.
- **What it forced (all three would have hit production setups too):**
  1. Each service loads its own config file (`api.yml`, `scheduler.yml`, `worker.yml` via `spring.config.name`). Three `application.yml` files on one classpath means only one wins.
  2. The API scans `com.jobscheduler.api` + `common` only, not all of `com.jobscheduler`. Otherwise it would also start a DuePoller, a Reaper and a Kafka listener.
  3. The Boot repackage writes a `*-exec.jar`, so the plain jar stays usable as a dependency. The Dockerfile copies the `-exec` jar.
- **Trade-off:** one shared Logback config, so log lines from all three apps show the same app label in this test. Not a production concern.
- **Measured:** the whole e2e class takes about 23 s warm (containers already pulled), and about 45 s on first run.

### ADR-020: Metrics design
- **Context:** the open ADRs (008, 009, 011, 012) need latency numbers, but until now the services only had counters.
- **Decision:**
  - **Start delay** = claim time minus `next_attempt_at`, recorded in `RunExecutor`. For a first try that is lateness against the due time, for a retry against the planned backoff time, and for a reaped run it includes the lost lease. This is the main SLO metric. Others: run time by type and outcome, claim time, poll time and batch size, backlog by state from Postgres every 5 s, and the age of the oldest due run.
  - **Histograms use fixed buckets** (`LatencyTimers`, 11–13 edges) instead of Micrometer's ~70 default ones. That keeps the series count small, and 1 s / 2 s / 5 s sit exactly on the SLO questions.
  - **Every known series is registered at 0 on startup**: each job type × outcome, claimed/skipped, and the reaper's from/to pairs.
  - **The dashboard headline is "started within 2 s"** (an exact bucket share), not a p99.
  - The dashboard is provisioned from `ops/grafana/dashboards/job-scheduler.json`, so it lives in git.
- **Found while verifying (2026-12-07, laptop, Docker Compose, 2 workers × 8 slots, smoke test = 101 jobs + 1 retry):**
  1. **Lazily created series lose their first burst.** Before pre-registering, Prometheus showed about 1 attempt in 5 min, while the raw counter said 101 SUCCEEDED + 1 FAILED. The series was born at its first event and first scraped already at 48. `increase()` treats the first sample as the baseline. After pre-registering at 0, `increase()` read 102.9 (101 + 1, plus Prometheus's window extrapolation).
  2. **The histogram is exact; quantiles read from it are not.** Diffing the cumulative buckets across one run matched Postgres row by row: ≤0.5 s 41/41, ≤1 s 75/75, ≤2 s 99/99, total 102/102. But `histogram_quantile` interpolates inside a bucket:
     - warm run: estimated p99 **4.0 s**, true p99 **2.0 s** (2–5 s bucket);
     - cold run: estimated p99 **29.6 s**, true p99 **12.0 s** (10–30 s bucket).
     A share at a bucket edge is exact, which is why the headline uses "≤ 2 s".
  3. **A 1-minute window right after a cold burst still contains that burst.** It showed a warm-run p99 of 9 s. That is right for a live dashboard but wrong for a benchmark. Benchmarks take exact numbers from Postgres (`job_attempt.started_at - job_run.next_attempt_at`) or from a bucket diff across the run.
- **Measured start delay, exact from Postgres, 102 attempts per run:**

  | Run | p50 | p95 | p99 | max | ≤ 2 s |
  |---|---|---|---|---|---|
  | Cold, 25 s after `up --build` | 10.18 s | 11.64 s | 12.01 s | 12.76 s | 2.0 % |
  | Warm #1 | 0.63 s | 1.94 s | 2.27 s | 2.38 s | 97.1 % |
  | Warm #2 | 0.66 s | 1.67 s | 2.02 s | 2.05 s | 97.1 % |

  Same run, from the metrics: warm claim p50 3 ms / p99 25 ms; scheduler poll p50 2 ms / p99 73 ms; max batch 38; peak busy slots 2 of 16. Workers were nowhere near saturated, so the warm tail of about 2 s is the 500 ms poll interval plus Kafka delivery, not capacity. That is input for ADR-008. The cold 10 s is the consumer-group join after a restart (ADR-009, ADR-017).
- **Trade-off:** pre-registration only covers known label values; a new job type gets its series at first use. Bucket edges are a guess about which questions matter; adding an edge is cheap if a new SLO needs one.

### ADR-021: Load test, and the ~100 jobs/s ceiling caused by nack-when-full
- **Setup:** `scripts/load-test.ps1` (k6 at a fixed arrival rate inside the compose network, then exact numbers from Postgres). Laptop, Docker Compose, 1 api, 1 scheduler, 2 workers × 3 consumers × 8 handler slots, 12 partitions. Jobs: `GENERATE_REPORT` with 10 ms of work. One unmeasured warm-up run (50/s) before each series.
- **Two invalid runs, discarded:** the laptop went into Modern Standby mid-run, and k6 recorded a 2 h 16 min request. The script now keeps Windows awake while it runs and marks a run INVALID if k6 takes more than 60 s longer than planned. A cold API right after wake also dropped submits (280 at 100/s), so a run with `dropped_iterations > 0` does not count as delivered load.
- **Before (2026-12-07, nack at once when all 8 slots are busy):**

  | Offered | Processed | Start p50 | Start p99 | ≤ 2 s | Peak Kafka backlog | Peak busy slots |
  |---|---|---|---|---|---|---|
  | 150/s | 95/s | 6.5 s | 35.3 s | 25.9 % | 1,846 | 10 / 16 |
  | 200/s (195 delivered) | 95/s | 17.5 s | 60.5 s | 9.7 % | 4,577 | 13 / 16 |
  | 250/s | 107/s | 29.1 s | 63.4 s | 5.7 % | 8,155 | 8 / 16 |

  Submit API p99 stayed 8–19 ms on clean runs, so the API was never the limit. The scheduler kept up too (oldest due run about 0.5 s), and the worker DB pool never had a waiting thread.
- **Diagnosis (Spring Kafka's listener timer, during the 250/s run):** 117 listener calls/s at 3 ms each, of which 99/s were claims. Six consumer threads that are 3 ms busy per record could do about 2,000/s, so the consumers were mostly idle. The other ~18 calls/s were nacks: all 8 slots were busy, so the record was nacked, and each nack pauses that consumer for 200 ms. 18 × 0.2 s ≈ 3.6 of the 6 consumers asleep at any moment. Meanwhile a 10 ms job frees its slot in tens of milliseconds, so slots emptied while the consumers that could fill them were asleep. ADR-017's "nack at once" kept long jobs from stalling the poll loop, but for short jobs it made the pause itself the bottleneck.
- **Decision:** wait up to `worker.slot-wait-ms` (2 s) for a slot, then nack. A short job frees a slot long before 2 s, so the wait replaces the 200 ms pause with milliseconds. A long job still gets the nack, and the poll loop cannot stall: worst case 50 records × 2 s = 100 s, under `max.poll.interval.ms` (300 s). New metrics: `worker_nacks_total`, `worker_slot_wait_seconds`, `worker_slot_hold_seconds` (the whole run, including the DB work around the handler).
- **Trade-off:** a consumer that waits does not poll its other partitions. With long jobs and a full worker, records on that consumer's partitions wait up to 2 s longer before being nacked and offered again.
- **After (same day, same setup, `worker.slot-wait-ms: 2000`):**

  | Offered | Processed | Start p50 | Start p99 | ≤ 2 s | Peak Kafka backlog | Peak busy slots |
  |---|---|---|---|---|---|---|
  | 200/s | 201/s | 0.36 s | 0.66 s | 100 % | 104 | 16 / 16 |
  | 250/s | 251/s | 0.40 s | 0.72 s | 100 % | 134 | 16 / 16 |
  | 400/s | 401/s | 0.49 s | 0.86 s | 100 % | 191 | 16 / 16 |

  The 100/s and 150/s runs right after the redeploy dropped 286 and 235 submits (the cold API again). Even so, the processed rate matched what was delivered, p99 was 2.6 s and 0.7 s, and the drain took 0.5 s and 0.4 s.
  - At 250/s, start p50 went from 29.1 s to 0.40 s, and the Kafka backlog peak from 8,155 to 134. Every job drained within 0.4 s of the last submit.
  - Inside the worker at 400/s: 0 nacks/s; slot wait 4.3 ms on average; slot hold 16.3 ms (10.6 ms handler + about 5.7 ms of Postgres around it: job lookup, attempt insert, fenced completion); claim 2.2 ms; host CPU 45 %. Busy slots now show 16/16 at peak, as they should: the slots are doing work, not sitting idle.
  - Rough slot capacity: 16 slots ÷ 16.3 ms ≈ 980 runs/s for 10 ms jobs. For longer jobs capacity scales with slots ÷ job length, which is what ADR-011 sizes.
- **Past the target (same setup):**

  | Offered | Delivered | Processed | Start p50 | Start p99 | ≤ 2 s | Peak due (waiting for poll) | Peak oldest due |
  |---|---|---|---|---|---|---|---|
  | 500/s | 500/s | 500/s | 0.56 s | 1.00 s | 100 % | 241 | 0.48 s |
  | 750/s | 710/s (2,409 dropped) | 665/s | 2.48 s | 6.19 s | 29.0 % | 2,413 | 3.59 s |
  | 1,000/s | 942/s (2,519 dropped) | 589/s | 18.8 s | 38.3 s | 4.3 % | 21,211 | 36.8 s |

  **The 500 jobs/s design target is met:** 30,000 jobs, 0 failures, 0 extra attempts, p99 start delay 1.0 s, drained 0.4 s after the last submit. Above about 550/s the backlog moves from Kafka to `due`. The bottleneck is now the scheduler's fixed 500 ms sleep between polls (ADR-008), not the worker. The API also started dropping submits at 750/s and up (submit p99 about 2 s). All of this runs on one laptop shared with k6, so treat the 750/1,000 numbers as "where the next limit is", not as hardware capacity.
