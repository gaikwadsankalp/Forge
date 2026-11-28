# Forge

Forge is a PostgreSQL-backed background job processing project. T1 provides the application entry point, validated configuration, a development database, Flyway integration, and database-aware Actuator health. T2 adds the job and attempt-history schema and a JDBC repository for inserting and finding jobs. T3 adds idempotent submission and job retrieval over HTTP. Worker execution and production attempt-history writes are planned for later tasks.

## Run locally

Install a Java 25 JDK and set `JAVA_HOME` to its installation directory. Put its `bin` directory on `PATH`. Start Docker Desktop in Linux containers mode (on Windows, enable its WSL 2 backend or another supported backend). Verify `java -version`, `docker info`, and `docker compose version`. The Maven Wrapper downloads Maven on first use.

From the repository root in PowerShell:

```powershell
docker compose up -d --wait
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

`POST /v1/jobs` returns **201** with `{"created":true,"job":{…}}` and a relative `Location: /v1/jobs/{id}` for a new job. A repeated key in the same queue returns **200** with `created:false` and the original row, including its timestamps, even when the new request supplies different valid values. Different queues have independent keys. Each keyless request creates a job.

| Request field | Contract |
| --- | --- |
| kind | Required nonblank string. Any kind can be submitted. |
| queue | Nonblank string, defaults to `default`. |
| payload | JSON value, defaults to `{}`. The response embeds JSON directly. |
| priority | JSON integer in the signed 32-bit range, defaults to 0. |
| runAt | ISO-8601 timestamp string with UTC or numeric offset. Past timestamps are valid. Defaults to the database transaction time. |
| maxAttempts | JSON integer of at least 1. Defaults to `forge.retry.default-max-attempts` (5 in the bundled configuration). |
| idempotencyKey | Nonblank string when used. Defaults to null. |

Omitting an optional field or supplying JSON null selects its default. `GET /v1/jobs/{id}` returns **200** with `{"job":{…},"attempts":[…]}`. Both endpoints use the same job representation: UUID, queue, kind, payload, lowercase status, priority, runAt, attempts, totalAttempts, maxAttempts, leaseId, lockedBy, lockedUntil, startedAt, idempotencyKey, lastError, createdAt, updatedAt and finishedAt. Times are ISO-8601 instants. The job’s `attempts` is a count; the outer `attempts` array contains history ordered by ascending lifetime attemptNo. History entries include id, jobId, attemptNo, workerId, startedAt, finishedAt, outcome and error. A new job starts ready with zero counters and empty history.

Invalid input or a malformed UUID returns **400**. An unknown UUID returns **404**. These errors use `application/problem+json` with status, title, detail and instance. Set `forge.api.enabled=false` to disable both job routes.

The partial unique index enforces idempotent **creation** across API processes. Future workers have at-least-once **execution** semantics and handlers must tolerate redelivery. Collection listing (`GET /v1/jobs` with keyset pagination) remains pending explicit phase assignment.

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

The current-cycle claim count is `attempts`. The lifetime count is `total_attempts`. The history table reserves a unique lifetime `attempt_no` per job, so future replay can reset the retry budget and preserve prior outcomes. The five approved decisions are in [the specification amendment](docs/spec-amendment.md).

| Variable | Default | Purpose |
| --- | --- | --- |
| SERVER_PORT | 8080 | Application HTTP port |
| POSTGRES_HOST | localhost | Database host seen by the application |
| POSTGRES_PORT | 5432 | Compose loopback port and application database port |
| POSTGRES_USER | forge | Development database role |
| POSTGRES_PASSWORD | forge_dev | Local development password |
| FORGE_WORKER_CONCURRENCY | 4 | Hikari maximum pool size defaults to concurrency plus four (8) |
| FORGE_LEASE_DURATION | 30s | Lease duration used to derive the heartbeat interval |
| FORGE_LEASE_HEARTBEATINTERVAL | duration / 3 | Explicit heartbeat interval |

The database is named `forge`. Supply private credentials through the environment for deployments. Compose reads a local `.env` file. Export the same variables in the application shell. In PowerShell, for example, set `$env:POSTGRES_PORT = "5433"` before starting Compose and Maven. Existing PostgreSQL volumes retain their original roles and credentials. Change the database role password explicitly when rotating credentials.

See `src/main/resources/application.yml` for all Forge defaults. Spring Boot accepts overrides such as `--forge.worker.queues=mail,bulk` or `--forge.lease.duration=45s` after the JAR name. At 45s the default heartbeat becomes 15s. API and worker flags reserve configuration for future run modes in the same JAR. Platform threads and graceful server shutdown are configured.

## Troubleshooting

- If Maven reports an unsupported release, check the JDK printed by the wrapper's `-version` command and correct `JAVA_HOME`.
- If Docker cannot connect, start Docker Desktop and check `docker info`. Inspect `docker compose logs postgres` for startup or authentication failures.
- If PostgreSQL cannot bind, choose a free `POSTGRES_PORT` for both processes and run `docker compose up -d --wait` again. If the application port is occupied, set `SERVER_PORT` and update the health URL.
