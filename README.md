# Forge

Forge is a PostgreSQL-backed background job processing project. T1 provides the application entry point, validated configuration, a development database, Flyway integration, and database-aware Actuator health. Job processing and application tables begin in later tasks.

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

## Test and package

Keep Compose running. The integration test boots the application against the configured PostgreSQL database and executes a query. The binding tests exercise the bundled defaults and specific overrides. Run the suite with default Forge settings.

```powershell
.\mvnw.cmd clean test
.\mvnw.cmd dependency:tree
.\mvnw.cmd clean verify
java -jar target/forge-0.0.1-SNAPSHOT.jar
```

Stop the first application before starting the JAR on the same port. Use Ctrl+C for graceful shutdown. `docker compose stop` stops PostgreSQL and preserves its named volume.

## Stack and configuration

Java 25, Spring Boot 4.0.x, Spring Framework 7, Spring MVC, Jackson 3, JdbcClient, HikariCP, PostgreSQL 16, Flyway, Jakarta Validation, Actuator and Micrometer. Maven uses Spring Boot dependency management for JUnit Jupiter, AssertJ, Awaitility and Testcontainers PostgreSQL. T1 tests use Compose. Flyway may create its own schema-history table on first start. T1 ships zero application migrations.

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

The database is named `forge`. Supply private credentials through the environment for deployments. Compose reads a local `.env` file. Export the same variables for the application and tests in their shell. In PowerShell, for example, set `$env:POSTGRES_PORT = "5433"` before starting Compose and Maven. Existing PostgreSQL volumes retain their original roles and credentials. Change the database role password explicitly when rotating credentials.

See `src/main/resources/application.yml` for all Forge defaults. Spring Boot accepts overrides such as `--forge.worker.queues=mail,bulk` or `--forge.lease.duration=45s` after the JAR name. At 45s the default heartbeat becomes 15s. API and worker flags reserve configuration for future run modes in the same JAR. Platform threads and graceful server shutdown are configured.

## Troubleshooting

- If Maven reports an unsupported release, check the JDK printed by the wrapper's `-version` command and correct `JAVA_HOME`.
- If Docker cannot connect, start Docker Desktop and check `docker info`. Inspect `docker compose logs postgres` for startup or authentication failures.
- If PostgreSQL cannot bind, choose a free `POSTGRES_PORT` for both processes and run `docker compose up -d --wait` again. If the application port is occupied, set `SERVER_PORT` and update the health URL.
