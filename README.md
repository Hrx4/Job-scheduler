# Distributed Job Scheduler

Accepts jobs over REST, runs each at least once on a pool of workers, never on two workers at once.
Postgres is the source of truth; Kafka only delivers runs to workers.

Stack: Java 21, Spring Boot 3, PostgreSQL, Kafka, Redis, Docker Compose, Prometheus + Grafana, Testcontainers.

## Modules

| Module      | Role                                                         | Port |
|-------------|--------------------------------------------------------------|------|
| `common`    | Domain enums, shared SQL, Flyway migrations                  | –    |
| `api`       | REST API, idempotency keys, runs Flyway on startup           | 8080 |
| `scheduler` | Polls due runs (SKIP LOCKED) → Kafka, reaper, cron next-run  | 8081 |
| `worker`    | Consumes runs, claims, runs handler, heartbeats, fencing     | 8082 |
| `e2e`       | Test only: api + scheduler + worker in one JVM, real Postgres + Kafka | – |

## How a job flows

```
client ──POST──▶ api ──insert job + run (PENDING)──▶ Postgres
                                                        │
scheduler (every 500 ms, SKIP LOCKED) ◀─────────────────┘
   PENDING → QUEUED (60 s lease), plan next cron run
   └──publish runId──▶ Kafka "jobs.high" / "jobs.normal" / "jobs.low" (by priority, 12 partitions each)
                          │
worker (consumer group) ◀─┘
   one listener per topic; 2 of 8 slots reserved for HIGH (ADR-010)
   claim QUEUED → RUNNING (30 s lease, attempt + 1) → commit offset
   run handler → SUCCEEDED | PENDING + backoff (scheduler retries) | DEAD
```

## Run locally

Needs JDK 21 and Docker. Host ports: Postgres **5433**, Redis **6380** (so they do not clash with
other local projects), Kafka 9092.

**Everything in containers** (API, scheduler, 2 workers + infra):

```bash
docker compose --profile apps up -d --build
docker compose --profile apps up -d --scale worker=4      # more workers
powershell -File scripts/smoke-test.ps1                   # 100 jobs end to end, checks no duplicates
powershell -File scripts/load-test.ps1 -Rate 500           # k6 at 500 jobs/s for 60 s, exact numbers (ADR-021)
powershell -File scripts/load-test.ps1 -Rate 250 -HighPct 5   # priority mix, start delay per priority (ADR-010)
powershell -File scripts/drain-test.ps1 -Workers 3        # drain 30k queued runs with N workers (ADR-011)
powershell -File scripts/chaos-kill-worker.ps1            # kill a worker mid-job, time crash recovery
powershell -File scripts/lease-test.ps1 -Lease 20 -HeartbeatMs 5000   # recovery + false takeovers per lease (ADR-009)
docker compose --profile tools up -d httpbin              # local HTTP target for callback tests
powershell -File scripts/timeout-test.ps1                 # durations per type + what each hang costs (ADR-012)
mvn -pl worker test -Dtest=LockBenchmarkTest -Dbenchmark=true -Dsurefire.failIfNoSpecifiedTests=false
                                                          # Postgres lease vs Redis lock (ADR-007)
docker compose --profile apps down                        # stop (add -v to wipe the database)
```

**Services from Maven** (for debugging), infra in Docker:

```bash
docker compose up -d                       # postgres, kafka, redis, prometheus, grafana
mvn clean install
mvn -pl api spring-boot:run                # start api first (migrates DB)
mvn -pl scheduler spring-boot:run
mvn -pl worker spring-boot:run
```

`LOCAL_WORKER_ENABLED=true` makes the API run jobs in-process with no scheduler, Kafka or worker.
That is the weeks 1–2 mode, and the API tests use it.

| UI         | URL                     |
|------------|-------------------------|
| Prometheus | http://localhost:9091 (host port 9091 avoids clashes; scrapes the compose services) |
| Grafana    | http://localhost:3000 (admin / admin), dashboard "Job Scheduler" is provisioned from `ops/grafana/dashboards/` |

Each service reads its own config file: `api.yml`, `scheduler.yml`, `worker.yml` (not `application.yml`), so
all three can share one classpath in the e2e test. Runnable jars are `*-exec.jar`.

Tests: `mvn install` runs everything (unit, per-service Testcontainers tests, then `e2e`). Docker must be running,
otherwise the container tests are skipped, not failed.

Design decisions and measured results: [DECISIONS.md](DECISIONS.md).

## Metrics

All on `/actuator/prometheus`; Grafana dashboard **Job Scheduler** shows them. Design and measurements: ADR-020.

| Metric | From | Meaning |
|---|---|---|
| `job_start_delay_seconds` {type} | worker | claim time − scheduled time. The main SLO; headline = share ≤ 2 s |
| `job_run_duration_seconds` {type, outcome} | worker | handler time; `_count` = attempts by outcome |
| `worker_claim_seconds` {result} | worker | one claim UPDATE; `skipped` = duplicate or cancelled delivery |
| `worker_handler_slots_busy` / `worker_handler_slots` | worker | saturation; busy = total means messages are nacked |
| `job_results_discarded_total` | worker | results dropped by fencing (lease lost) |
| `scheduler_poll_seconds`, `scheduler_batch_size` | scheduler | cost of one poll and how many runs it moved |
| `runs_backlog` {state}, `runs_oldest_due_seconds` | scheduler | open work from Postgres; oldest due age is the alert signal |
| `jobs_submitted_total`, `runs_queued_total`, `reaper_recovered_total` | api / scheduler | flow and recovery counters |

For benchmark numbers use exact values from Postgres, not `histogram_quantile` (it interpolates inside a bucket):

```sql
SELECT percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM a.started_at - r.next_attempt_at))
FROM job_attempt a JOIN job_run r ON r.id = a.run_id WHERE a.started_at > now() - interval '1 minute';
```

## API

All `/api/v1/**` calls need `X-API-Key` (default `dev-key`, set with `API_KEYS`).

```bash
curl -X POST localhost:8080/api/v1/jobs -H "X-API-Key: dev-key" -H "Content-Type: application/json" \
  -H "Idempotency-Key: report-4412" \
  -d '{"type":"GENERATE_REPORT","payload":{"reportId":4412},
       "schedule":{"kind":"CRON","cron":"0 0 9 * * MON-FRI","timeZone":"Asia/Kolkata"}}'
```

| Method | Path                             | Notes                                          |
|--------|----------------------------------|------------------------------------------------|
| POST   | `/api/v1/jobs`                   | 201 new, 200 same key + body, 409 key reused   |
| GET    | `/api/v1/jobs/{id}`              | with `latestRun` and `nextRunAt`               |
| GET    | `/api/v1/jobs?status&type&from&to&cursor&limit` | cursor-paginated, newest first  |
| GET    | `/api/v1/jobs/{id}/runs`         | runs with attempts                             |
| POST   | `/api/v1/jobs/{id}/cancel`       | 202                                            |
| POST   | `/api/v1/jobs/{id}/pause`, `/resume` | recurring jobs only                        |
| GET    | `/api/v1/dead-letter?type&cursor`| DEAD runs with last error                      |
| POST   | `/api/v1/runs/{id}/requeue`      | 202, fresh retry budget                        |

Errors: `{ "code", "message", "traceId" }`.

Built-in job types (demo handlers): `SEND_EMAIL` (`to`), `GENERATE_REPORT` (`durationMs`,
`failUntilAttempt` for testing retries), `HTTP_CALLBACK` (`url`, `body`; sends `Idempotency-Key: <runId>`).

Cron uses Spring's 6-field format: `second minute hour day-of-month month day-of-week`.

## Policies

- **Retries:** delay = min(10 s · 2^(attempt-1), 10 min) + random(0, 10 s). `NonRetryableException` goes straight to DEAD.
- **Misfires:** if fire times were missed, run once now, then skip to the next future fire time. No backlog.
- **Resume:** next fire time is computed from now; times missed while paused are skipped.
- **Requeue:** `attempt_count` never goes down (it is the fencing token). Requeue sets `attempt_base`
  so the run gets a fresh `maxRetries` budget.

## Build plan

| Weeks | Build                                                                      | Guarantee                       |
|-------|----------------------------------------------------------------------------|---------------------------------|
| 1–2 ✅ | API, three tables (Flyway), single in-process worker, Docker Compose       | Jobs durable and queryable      |
| 3–4 ✅ | Scheduler poller (SKIP LOCKED), Kafka, many workers, retries, DEAD state   | Survive failures, scale out     |
| 5–6 ✅ | Claim + fencing, heartbeats, reaper, timeouts; Redis lock variant          | No double run, crash recovery   |
| 7 ✅  | Cron, misfire policy, pause/resume, idempotency keys; Testcontainers tests | Recurring jobs, safe retries    |
| 8 ✅  | Metrics, Grafana dashboard, chaos test, k6 load test (500 jobs/s met)    | Measured numbers                |
