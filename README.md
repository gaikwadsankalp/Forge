# Forge

Forge is a Java 25 background job service backed by PostgreSQL. Producers enqueue and inspect jobs over HTTP. Bounded worker pools claim jobs with renewable leases, record attempt history and recover abandoned work. Delivery is at least once. Queue statistics and process-local Micrometer metrics expose current state and activity.

Read the [architecture](docs/architecture.md), [delivery semantics](docs/semantics.md) and [claim query plan](docs/explain-claim.md). The [benchmark results](docs/benchmarks.md) cover throughput, claim latency and recovery after a worker JVM is killed.

## Run with Docker Compose

From a fresh clone, run `docker compose up -d --build`. Compose starts PostgreSQL, the API on loopback port 8080 and two worker JVMs. They share one application image. The `api` Spring profile disables workers and the `worker` profile runs workers without a web server. Allow the API to finish its first migration, then run:

```sh
curl --fail http://localhost:8080/actuator/health
python examples/python_client.py
docker compose ps
```

The Python 3 example submits an echo job and prints its terminal state and attempt history. Pass `--key demo` on successive calls to reuse the same job. Use `--url` if you change the host port. Stop the stack with `docker compose down`. PostgreSQL data persists in the named volume. The default credentials are for local development.

## Run with a local JDK

Install a Java 25 JDK and set `JAVA_HOME` to its installation directory. Put its `bin` directory on `PATH`. Start Docker Desktop in Linux containers mode (on Windows, enable its WSL 2 backend or another supported backend). Verify `java -version`, `docker info`, and `docker compose version`. The Maven Wrapper downloads Maven on first use.

From the repository root in PowerShell:

```powershell
docker compose up -d --wait postgres
docker compose ps
.\mvnw.cmd -version
.\mvnw.cmd spring-boot:run
```

In a second PowerShell window:

```powershell
Invoke-RestMethod http://localhost:8080/actuator/health
```

A healthy application returns HTTP 200 with a JSON body containing `"status":"UP"`. On Linux or macOS use `./mvnw` and `curl -i http://localhost:8080/actuator/health`.

## Job API

From PowerShell, enqueue a job, repeat the request, then retrieve its history:

```powershell
$uri = "http://localhost:8080/v1/jobs"
$body = @{ kind = "echo"; payload = @{ message = "Hello Forge" }; idempotencyKey = [guid]::NewGuid().ToString() } | ConvertTo-Json
$first = Invoke-RestMethod -Method Post -Uri $uri -ContentType 'application/json' -Body $body
$repeat = Invoke-RestMethod -Method Post -Uri $uri -ContentType 'application/json' -Body $body
Invoke-RestMethod -Uri "$uri/$($first.job.id)"
```

`POST /v1/jobs` returns **201** with `{"created":true,"job":{…}}` and a relative `Location: /v1/jobs/{id}` for a new job. A repeated key in the same queue returns **200** with `created:false` and the currently persisted row, without changing its timestamps, even when the new request supplies different valid values. Different queues have independent keys. Each keyless request creates a job.

| Request field | Contract |
| --- | --- |
| kind | Required nonblank string. Any kind can be submitted. |
| queue | Nonblank string, defaults to `default`. |
| payload | JSON value, defaults to `{}`. The response embeds JSON directly. |
| priority | JSON integer in the signed 32-bit range, defaults to 0. |
| runAt | ISO-8601 timestamp string with UTC or numeric offset. Past timestamps are valid. Defaults to the database transaction time. |
| maxAttempts | JSON integer of at least 1. Defaults to `forge.retry.default-max-attempts` (5 in the bundled configuration). |
| idempotencyKey | Nonblank string when used. Defaults to null. |

Omitting an optional field or supplying JSON null selects its default. `GET /v1/jobs/{id}` returns **200** with `{"job":{…},"attempts":[…]}`. The job routes use the same job representation: UUID, queue, kind, payload, lowercase status, priority, runAt, attempts, totalAttempts, maxAttempts, leaseId, lockedBy, lockedUntil, startedAt, idempotencyKey, lastError, createdAt, updatedAt and finishedAt. Times are ISO-8601 instants. The job’s `attempts` is a count; the outer `attempts` array contains history ordered by ascending lifetime attemptNo. History entries include id, jobId, attemptNo, workerId, startedAt, finishedAt, outcome and error. A new job starts ready with zero counters and empty history.

Invalid input or a malformed UUID returns **400**. An unknown UUID returns **404**. These errors use `application/problem+json` with status, title, detail and instance. Set `forge.api.enabled=false` to disable all job routes.

The partial unique index enforces idempotent **creation** across API processes. Forge targets at-least-once execution. A handler may run again after failure and must tolerate redelivery. List jobs with `GET /v1/jobs`. Optional `queue` and lowercase `status` filters select matching jobs. Pages contain `jobs` in descending creation time and UUID order. The default limit is 50 (range 1–200). Pass the returned `nextCursor` as `cursor` with the same filters for the next page. A null cursor in the response marks the last page.

## Worker runtime (T9)

Each enabled `WorkerRuntime` starts one heartbeat scheduler and one global lease sweeper, then a fixed pool of `forge.worker.concurrency` platform threads (default 4). Each thread runs one persistent `ClaimLoop`, claims a single job and executes it before polling again. Its name includes the runtime UUID and thread number and is stored in `locked_by`. Set concurrency to 1 for serial execution, or `forge.worker.enabled=false` for API-only operation.

Loops start at staggered positions in `forge.worker.queues` (default `default`). After every queue visit, the cursor advances and wraps in configured order. A busy queue can supply one job per visit. Ordering applies within each queue.

After a complete empty pass, a loop sleeps for `forge.worker.poll-min` (default 100ms). Subsequent idle passes double the upper bound up to `forge.worker.poll-max` (default 2s). Jitter selects a delay in the upper half of the window while respecting the configured minimum. A repository error also triggers an interruptible wait. Each loop resets its backoff on a successful claim. These waits leave the persisted retry schedule untouched.

`JobExecutor` registers each committed claim with the shared heartbeat manager and deregisters that execution after its fenced outcome. The immutable `HandlerRegistry` indexes Spring-managed handlers by kind and rejects blank or duplicate registrations at startup. An unknown kind can be enqueued and becomes a permanent failure at execution.

Within a queue, only ready jobs due by PostgreSQL time qualify. Higher priority wins, then earlier `run_at`, then ascending UUID. The claim CTE locks a candidate with `FOR UPDATE SKIP LOCKED`. Competing claimers skip that row while the winner changes it to running in the same statement. Each claim receives a fresh lease UUID, so two claims by the same worker have different ownership tokens. Claiming consumes a retry opportunity and starts a lifetime execution, incrementing both attempt counters atomically.

The READ COMMITTED claim transaction commits before the handler starts. Other connections can see the running job and take its row lock during execution, and the handler occupies no pool connection. Completion and failure lock the matching running row and then sample PostgreSQL time. Only the current token with a strictly future deadline can commit an outcome. Success clears the lease and records the finish time. A retryable failure preserves the error and schedules the next claim. A permanent or exhausted failure becomes dead.

To try both handlers on an isolated queue, start the application with `--forge.worker.queues=demo` and submit these JSON bodies to `POST /v1/jobs`. Poll the returned Location until the status becomes succeeded.

```json
{"queue":"demo","kind":"echo","payload":{"message":"hello"}}
```

```json
{"queue":"demo","kind":"sleep","payload":{"ms":25}}
```

Echo logs the job ID and attempt. Sleep accepts a nonnegative integer millisecond duration and propagates interruption.

Run `./mvnw -Dtest=ClaimRepositoryIT test` for the PostgreSQL ownership and lock tests. `./mvnw -Dtest=SingleWorkerIT test` includes the 1,000-job single-worker check. Both use isolated Testcontainers data.

Run `./mvnw -Dtest=ConcurrentWorkerIT test` for the four-worker PostgreSQL tests, including lease renewal, connection availability, mixed outcomes and queue rotation. To repeat the bulk test alone, run `./mvnw '-Dtest=ConcurrentWorkerIT#processesFiveThousandJobs' test`. Four handlers must enter concurrently before release. In each verified failure-free run the recorder observed 5,000 invocations for 5,000 distinct jobs. Every job succeeded with one claim and one succeeded history. Forge still provides at-least-once delivery.

The focused unit tests run with `./mvnw -Dtest=WorkerRuntimeTest,IdleBackoffTest,HandlerRegistryTest test`.

## Fenced outcomes and attempt history (T5)

A running job belongs to the current lease token. Completion and failure lock the row by job ID, running status and token. After acquiring the lock, PostgreSQL samples `clock_timestamp()` once. Ownership requires `locked_until > t`, so a worker that waits for the row lock can lose ownership during the wait. Equality is already expired, even before any sweeper changes the row.

Within a `TransactionTemplate` transaction, the accepted update returns the lifetime execution number, original worker and start time, result, error and decision timestamp. The history insert consumes that row. Its `finishedAt` matches the job’s `updatedAt`, including on a retry when the job has a null `finishedAt`. A history constraint violation rolls back the whole update, preserving the running row and its original lease. The worker logs persistence failures separately from handler errors.

A rejected result produces zero history rows and a warning identifying the job, worker, lease token and operation. The worker discards the stale result and continues polling. Rejected ownership checks increment `forge.jobs.lease.lost`. Fencing covers PostgreSQL job state. External side effects still require idempotent handlers under at-least-once execution.

`GET /v1/jobs/{id}` returns accepted outcomes in ascending lifetime attempt number. Retry limits use the current-cycle count. History uses `total_attempts` from the claim, which can exceed the current-cycle count. Jobs executed before T5 can legitimately have missing history. T5 records new outcomes without backfilling older executions.

The packaged JAR returned this history entry for an echo job on PostgreSQL 16.11.

```json
{
  "id": 1,
  "jobId": "207c56ff-1ca3-4951-8ae7-e498f89265e7",
  "attemptNo": 1,
  "workerId": "forge-f516c185-c3c8-4fbd-bf5d-3eabf4c24738",
  "startedAt": "2026-11-28T18:00:51.828374Z",
  "finishedAt": "2026-11-28T18:00:51.834724Z",
  "outcome": "succeeded",
  "error": null
}
```

A sleep job with `{"ms":-1}` and a two-attempt budget returned these history entries in order (selected fields).

| attemptNo | outcome | error |
| ---: | --- | --- |
| 1 | failed_retry | sleep requires a nonnegative integer ms |
| 2 | failed_dead | sleep requires a nonnegative integer ms |

Run `./mvnw -Dtest=OutcomeHistoryIT test` for token rejection, observed lock waits across expiry, forced transaction rollbacks and five repetitions of the three competing-outcome races. `./mvnw -Dtest=WorkerHistoryApiIT,SingleWorkerIT test` checks the HTTP history, worker error paths and the 1,000-job run. In PowerShell, quote the complete `-Dtest=...` argument.

T5 updates three T4 history expectations. A retry followed by success now records `failed_retry, succeeded`. An exhausted two-attempt job records `failed_retry, failed_dead`. The 1,000-job run requires one `succeeded` row numbered 1 for each job, with matching execution timestamps. Claims and rejected worker writes still create zero history rows.

## Heartbeats and lease loss (T6)

After a claim commits, the worker registers a fresh `RunningJob` for that lease token. One shared platform thread runs `HeartbeatManager`, which renews active executions at a fixed delay. Handlers run outside database transactions. With `forge.worker.enabled=false`, the scheduler stays off.

A heartbeat locks the running row by job ID and token, then samples the PostgreSQL clock once. A strictly future deadline permits renewal. The database sets `updated_at` to the decision time and `locked_until` to that time plus the lease duration. Equality is expired. Heartbeats cannot revive expired leases. Renewal preserves the token, counters and attempt history.

If PostgreSQL rejects renewal, the manager stops renewing that execution. Its handler can observe `ctx.leaseLost().get()` and return. The sleep handler checks at intervals of up to 100 ms. Other handlers choose when to check. The worker discards a confirmed-stale result and deregisters the execution after outcome processing. Completion and failure still check ownership in PostgreSQL. A database exception leaves ownership uncertain. The scheduler logs it, continues with other executions and retries on a later tick. If the outage lasts past expiry, the next renewal is rejected.

The default lease is 30s. The default heartbeat interval is one third of the configured duration (10s at the default). Both durations must be positive and the interval must be shorter than the lease. To observe multiple renewals, start the packaged application against Compose PostgreSQL with a fresh queue and submit a five-second sleep:

```sh
java -jar target/forge-0.0.1-SNAPSHOT.jar --forge.worker.queues=t6-demo --forge.lease.duration=1500ms --forge.lease.heartbeat-interval=250ms
```

```sh
curl -i -H 'Content-Type: application/json' http://localhost:8080/v1/jobs \
  -d '{"queue":"t6-demo","kind":"sleep","payload":{"ms":5000}}'
```

Poll the returned `Location` while the job runs. The same token receives successive deadlines. After success, the lease fields are null and history contains one succeeded attempt.

Run the focused PostgreSQL, scheduler, handler and regression checks with:

```sh
./mvnw '-Dtest=HeartbeatRepositoryIT,HeartbeatManagerTest,HeartbeatWorkerIT,HandlersTest' test
./mvnw '-Dtest=OutcomeHistoryIT#lockWaitCrossingExpiryRejectsWorkerWrite,SingleWorkerIT#drainsOneThousandJobs' test
```

`HeartbeatRepositoryIT` repeats all three heartbeat/outcome races five times, forcing both lock orders. The post-lock expiry test observes the waiting PostgreSQL backend before the deadline. The worker integration tests observe successive database deadlines during a long sleep and replace a token while a cooperative handler is running.

## Expired leases and crash recovery (T7)

Every enabled runtime runs one `LeaseSweeper` on a dedicated platform thread, independently of heartbeats. It sweeps **all queues in the database**, including queues this worker does not consume. The first pass starts after `forge.sweeper.interval` (default 5s). Each subsequent pass starts one interval after the previous pass finishes. Each pass processes at most `forge.sweeper.batch` jobs (default 100). For example, pass `--forge.sweeper.interval=1s --forge.sweeper.batch=20` to the JAR. Both settings must be positive. An API-only process with `forge.worker.enabled=false` starts neither scheduler.

Each pass opens a READ COMMITTED transaction. PostgreSQL selects expired running rows in deadline order using the existing expiry index predicate and `FOR UPDATE SKIP LOCKED`. The locks stay held to commit. Independent sweepers can divide the work, and a busy row can be picked up on a later pass. The interval, backlog and competing row locks affect recovery latency.

For each locked candidate, the update rechecks the running state, the observed token and `locked_until <= statement_timestamp()`. PostgreSQL supplies all lease times. Equality is expired, and a heartbeat cannot resurrect an expired lease.

| Current-cycle budget | Recovered job |
| --- | --- |
| `attempts < max_attempts` | Ready immediately. `run_at` is the recovery time and `finished_at` is null. |
| `attempts >= max_attempts` | Dead. `finished_at` is the recovery time. |

Both transitions clear the lease, set `last_error` to `lease expired` and preserve both counters. Each accepted update inserts one `lease_expired` history row with the original worker, start time and lifetime attempt number. Its finish time matches the job update. A history conflict rolls back the entire batch. A later scheduled pass can retry a database failure. Reclaiming a ready job generates a fresh token and increments both counters.

In the simulated crash integration test, worker A stays inside a blocking handler after its last heartbeat. The test waits for expiry on the database clock. The scheduled sweeper requeues attempt 1, worker B claims and completes attempt 2, and A's late result is rejected. The same job has exactly two ordered outcomes, `lease_expired` and `succeeded`. External side effects still require idempotent handlers under at-least-once delivery.

Run the focused checks with Docker available.

```sh
./mvnw '-Dtest=SweepRepositoryIT,SweepConcurrencyIT' test
./mvnw '-Dtest=CrashRecoveryIT,LeaseSweeperTest,SingleWorkerIT#drainsOneThousandJobs' test
```

The concurrency suite holds locks on separate PostgreSQL connections and repeats the two-sweeper and heartbeat races five times. The T7 database tests use separate schemas in Testcontainers so global sweeps cannot consume fixtures from the earlier phases.

## Handler retries, dead jobs and replay (T8)

For a retryable handler error with budget remaining, Forge calculates a delay in Java from the current-cycle attempt. The upper bound is `min(cap, base × 2^(attempts − 1))`. Full jitter samples uniformly from whole nanoseconds starting at zero and strictly below that bound. An injected random generator supplies the bits. The calculator checks the saturation exponent before scaling, so even the largest positive attempt number takes bounded work.

| Setting | Default | Meaning |
| --- | --- | --- |
| `forge.retry.base` | 2s | First-attempt upper bound, limited by the cap |
| `forge.retry.cap` | 5m | Maximum upper bound in every cycle |
| `forge.retry.default-max-attempts` | 5 | Claim budget when submission omits `maxAttempts` |

Both durations must be positive. A cap below the base applies from attempt one. With the defaults, the first three bounds are 2s, 4s and 8s. The bound reaches 256s on attempt eight and 300s on attempt nine.

On failure PostgreSQL locks the matching running job and samples the database clock. A live retry clears the lease and sets `run_at` to that decision time plus the delay, truncated to PostgreSQL microseconds. The `failed_retry` history finishes at the decision time. Claims must wait for `run_at`. Zero delay is immediately eligible. T7 still requeues an expired lease immediately when budget remains.

Ordinary handler exceptions use the remaining budget. A `PermanentJobException`, an unknown handler kind, or exhaustion sends the job directly to `dead`, the dead-letter queue. This writes one `failed_dead` history, preserves the original schedule and consumes only the claim already made. Enqueue still accepts unknown kinds.

Submit either example to `POST /v1/jobs`.

```json
{"kind":"flaky","payload":{"failures":2},"maxAttempts":5}
```

`flaky` requires a JSON object with a nonnegative 32-bit integer `failures`. It fails the first configured number of attempts in **each cycle**. The example succeeds on attempt three. Invalid input is permanent.

```json
{"kind":"poison","maxAttempts":5}
```

`poison` ignores its payload and fails permanently on attempt one. Replaying it preserves its input, so the next execution fails permanently again.

### Replay a dead job

Send `POST /v1/jobs/{id}/replay` with an empty body. HTTP **200** returns `{"job":{…},"attempts":[…]}` with the ready job and its ordered history as of the replay transaction. HTTP **409** means the job exists in another state, **404** means the ID is missing, and **400** means the UUID is malformed. Errors use the existing ProblemDetail format. A worker can claim the replayed job as soon as the transaction commits.

Replay keeps the same ID, input, idempotency key, maximum attempts, lifetime counter and history. It resets the cycle count to zero, clears execution timestamps and error, and makes the job due at database time. Two requests racing on the same dead state have one winner. A later dead transition can be replayed again.

| Flaky job with two initial failures and a two-claim budget | Cycle attempts | Lifetime attempts | Ordered history |
| --- | ---: | ---: | --- |
| First cycle ends dead | 2 | 2 | 1 failed_retry, 2 failed_dead |
| Replay returns ready | 0 | 2 | Same two rows |
| Second cycle ends dead | 2 | 4 | 1 failed_retry, 2 failed_dead, 3 failed_retry, 4 failed_dead |

Attempts 1 and 3 in lifetime history both use first-attempt jitter. Forge delivers at least once. Lease fencing protects PostgreSQL job state. External side effects require idempotent handlers.

Run the focused checks with Docker available.

```sh
./mvnw '-Dtest=BackoffCalculatorTest,RetryRepositoryIT' test
./mvnw '-Dtest=RetryWorkerIT,ReplayApiIT' test
```

## Shutdown and maximum runtime (T10)

On SIGTERM, Spring starts graceful HTTP shutdown and worker draining in the same lifecycle phase. Forge closes the claim gate and wakes idle loops immediately. A claim admitted before closure can still commit. Each loop accounts for that claim until its handler and fenced outcome finish. Heartbeats and the sweeper continue during the single, monotonic drain budget (`forge.worker.drain-timeout`, default 20s). When all workers finish early, shutdown proceeds immediately.

At the drain deadline Forge closes handler registration and interrupts remaining handlers. A claim that commits after this cutoff stays running for expiry recovery. Both schedulers stop accepting work. A heartbeat already in the database can still finish. Forge joins the actual worker and scheduler threads and allows five seconds for cleanup. If a thread remains alive, synchronous stop reports a failure and a daemon waits for actual termination before signaling lifecycle callbacks. Spring's worker/web phase budget covers at least the drain, cleanup and one second of scheduling allowance. A handler that outlives this budget may lose access to application resources during context shutdown.

On each heartbeat pass, the manager compares elapsed execution time with `forge.lease.max-runtime` (default 5m). At or beyond the limit it stops renewing that claim and requests interruption once. Scheduler delays and slow database operations can delay detection. Both duration settings require positive values and accept subsecond intervals.

Assignment, outcome entry, deregistration and interrupt delivery use the same registry lock. The manager checks the specific execution object carrying the immutable lease token before interrupting its thread. Outcome entry clears a pending execution-specific interrupt before JDBC work or thread reuse. A timeout alone does not establish lease loss. PostgreSQL still decides whether to accept an outcome. An interrupted handler that throws can record an ordinary retry or exhausted failure while its lease is live.

Java interruption is cooperative. A handler can ignore it and continue external work. An unfinished lease can expire, allowing the sweeper to record `lease_expired` and another worker to claim the job. Fencing rejects stale writes to Forge. External side effects can still be duplicated under at-least-once delivery.

Run the focused checks with Docker available:

```sh
./mvnw '-Dtest=ShutdownIT,ExecutionInterruptTest,WorkerRuntimeTest' test
./mvnw '-Dtest=SingleWorkerIT#drainsOneThousandJobs,ConcurrentWorkerIT#processesFiveThousandJobs' test
```

## Concurrency and recovery tests (T11)

`MultiRuntimeIT` starts eight independent runtimes in one JVM against PostgreSQL. Each has one platform worker, one heartbeat scheduler and one sweeper. They share a test connection pool capped at 28. The test holds the first eight handlers open until PostgreSQL shows eight running jobs with distinct live leases and a renewal for each. It then releases the handlers and drains the 10,000-job queue.

Every handler entry commits a row to a test-only execution ledger. PostgreSQL timestamps entry and exit. Grouping by job ID detects repeat calls. Comparing each entry with the latest prior exit for that job detects overlap. A control runs both simultaneous and sequential duplicates to check the distinction. The workload compares the original job IDs with the ledger and attempt history.

`CrashRecoveryIT` simulates heartbeat loss while the original handler remains blocked. A scheduled sweep records expiry, a second runtime completes the job, and PostgreSQL rejects the original worker's late completion, heartbeat and failure. Recovery gives at-least-once delivery. External effects still need idempotency. Real process-kill testing and performance benchmarks belong to T14.

Run with Docker available.

```sh
for run in 1 2 3 4 5; do
  ./mvnw '-Dtest=MultiRuntimeIT,CrashRecoveryIT' test || exit 1
done
```

All five consecutive runs passed with Temurin 25.0.5.1, Maven 3.9.11 and PostgreSQL 16.11 under Testcontainers 2.0.5. Maven elapsed times were 31.931, 25.561, 27.915, 28.065 and 29.747 seconds. Across the five isolated workloads, all 50,000 jobs succeeded on attempt one, with 50,000 ledger entries, zero duplicate or overlapping executions, and five successful simulated recoveries.

## Test and package

Start Docker. The test JVM starts its own PostgreSQL 16.11 Testcontainer on a dynamic port and runs Flyway. Surefire runs the repository and schema integration tests (including `*IT` classes) in the test phase, along with the context test. Compose is needed only when running the development application. The binding tests exercise the bundled defaults and specific overrides. Run the suite with default Forge settings.

```powershell
.\mvnw.cmd clean test
.\mvnw.cmd dependency:tree
.\mvnw.cmd clean verify
java -jar target/forge-0.0.1-SNAPSHOT.jar
```

To run just the five repetitions of the 20-request HTTP concurrency test, use `./mvnw -Dtest=ConcurrentEnqueueIT test` (PowerShell: `.\mvnw.cmd "-Dtest=ConcurrentEnqueueIT" test`).

On Linux or macOS the build commands are `./mvnw clean test`, `./mvnw dependency:tree`, and `./mvnw clean verify`.

Stop the first application before starting the JAR on the same port. Use Ctrl+C for graceful shutdown. `docker compose stop` stops PostgreSQL and preserves its named volume.

## Stack and configuration

Java 25, Spring Boot 4.0.x, Spring Framework 7, Spring MVC, Jackson 3, JdbcClient, HikariCP, PostgreSQL 16, Flyway, Jakarta Validation, Actuator and Micrometer. Maven uses Spring Boot dependency management for JUnit Jupiter, AssertJ, Awaitility and Testcontainers PostgreSQL. On startup Flyway applies V1 (jobs) and V2 (job_attempts) and records their checksums in flyway_schema_history.

Jobs carry a UUID, JSONB payload, scheduling and lease metadata. Running jobs require a token, worker and deadline, including while awaiting expiry recovery. Other statuses require all three fields to be null. The partial unique index scopes non-null idempotency keys by queue. Direct repository insertion enforces uniqueness. The enqueue service resolves a conflicting key and returns the persisted job.

The current-cycle claim count is `attempts`. The lifetime count is `total_attempts`. The history table reserves a unique lifetime `attempt_no` per job, so replay can reset the retry budget and preserve prior outcomes. The five approved decisions are in [the specification amendment](docs/spec-amendment.md).

| Variable | Default | Purpose |
| --- | --- | --- |
| SERVER_PORT | 8080 | Application HTTP port |
| POSTGRES_HOST | localhost | Database host seen by the application |
| POSTGRES_PORT | 5432 | Compose loopback port and application database port |
| POSTGRES_USER | forge | Development database role |
| POSTGRES_PASSWORD | forge_dev | Local development password |
| FORGE_WORKER_CONCURRENCY | 4 | Execution threads per runtime. Hikari maximum pool size defaults to concurrency plus four (8) |
| FORGE_LEASE_DURATION | 30s | Lease duration used to derive the heartbeat interval |
| FORGE_LEASE_HEARTBEATINTERVAL | duration / 3 | Explicit heartbeat interval |

The database is named `forge`. Supply private credentials through the environment for deployments. Compose reads a local `.env` file. Export the same variables in the application shell. In PowerShell, for example, set `$env:POSTGRES_PORT = "5433"` before starting Compose and Maven. Existing PostgreSQL volumes retain their original roles and credentials. Change the database role password explicitly when rotating credentials.

See `src/main/resources/application.yml` for all Forge defaults. Spring Boot accepts overrides such as `--forge.worker.queues=mail,bulk` or `--forge.lease.duration=45s` after the JAR name. At 45s the default heartbeat becomes 15s. The API and worker flags independently enable the job routes and the claim loop in the same JAR. Platform threads and graceful server shutdown are configured.

## Troubleshooting

- If Maven reports an unsupported release, check the JDK printed by the wrapper's `-version` command and correct `JAVA_HOME`.
- If Docker cannot connect, start Docker Desktop and check `docker info`. Inspect `docker compose logs postgres` for startup or authentication failures.
- If PostgreSQL cannot bind, choose a free `POSTGRES_PORT` for both processes and run `docker compose up -d --wait` again. If the application port is occupied, set `SERVER_PORT` and update the health URL.

## Queue statistics and metrics

`GET /v1/queues/{queue}/stats` returns counts for all four job states in one PostgreSQL snapshot. Ready includes scheduled work. `oldestReadyAgeSeconds` measures whole seconds since the oldest due ready job became eligible, or null when none is due. Unknown queues return zero counts.

Meters are process-local. Web-enabled processes expose them at `/actuator/metrics`. The headless worker profile maintains its own registry and emits configured transition logs. The counters `forge.jobs.claimed`, `forge.jobs.succeeded`, `forge.jobs.failed.retry`, `forge.jobs.failed.dead` and `forge.jobs.lease.expired` count committed transitions. `forge.jobs.lease.lost` counts rejected heartbeat or outcome checks. `forge.claim.latency` times each claim query, including empty polls. `forge.job.duration` records database elapsed time from claim to accepted worker outcome when the start timestamp is available. Process counters reset on restart.

Enable `LOGGING_LEVEL_COM_FORGE_METRICS=DEBUG` and `LOGGING_STRUCTURED_FORMAT_CONSOLE=ecs` for JSON transition events with jobId and workerId. Identifiers stay out of metric tags.

## Benchmark results

Median jobs/s across three runs of 20,000 jobs on a Ryzen 7 6800HS laptop with PostgreSQL 16.11 in Docker. Every measured run recorded zero duplicate invocations.

| Worker runtimes | Noop + ledger | Sleep 20 ms + ledger |
| ---: | ---: | ---: |
| 1 | 480.18 | 41.84 |
| 2 | 902.97 | 83.79 |
| 4 | 1614.34 | 130.53 |
| 8 | 2464.54 | 264.66 |

After SIGKILL of one of two headless worker JVMs, the survivor completed all 200 jobs. Four required redelivery. First recovery was observed after 33.327 seconds. See the [method, latency measurements and reproduction commands](docs/benchmarks.md).
