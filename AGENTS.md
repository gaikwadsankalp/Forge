# AGENTS.md — Forge

Stack: Java 25 (21 fallback), Spring Boot 4.0.x, Maven wrapper,
PostgreSQL 16+, Flyway, JdbcClient, JUnit Jupiter (version managed by Spring Boot), AssertJ, Awaitility,
Testcontainers.

- This is Spring Boot 4 / Spring Framework 7.
  Jackson 3 packages are tools.jackson.*;
  never import com.fasterxml.jackson.databind.
  Do not rely on Boot 3 APIs from memory;
  use the starters Spring Initializr generates for 4.0.x.

- No JPA/Hibernate, no Lombok, no new dependencies without asking.

- SQL only inside JdbcJobRepository.
  Use PostgreSQL time for leases. Evaluate worker ownership against a database
  timestamp sampled after locking the row. Use > for a live lease and <= for expiry.

- Never hold a connection or transaction while a handler runs.

- Use TransactionTemplate inside worker classes;
  @Transactional only on service methods called from other beans.

- Guard every job-state mutation by its expected source state. Claim locks a due
  ready row and installs a fresh lease_id. Heartbeat, completion and worker-reported
  failure require job ID, running status, the caller’s lease token and a live deadline.
  Sweep locks an expired running row and rechecks its observed lease token and deadline.
  Replay conditionally updates a dead row. locked_by identifies the worker for
  diagnostics. lease_id identifies the individual claim.

- Inject Clock and RandomGenerator.

- Tests: ./mvnw test
  (Docker required for Testcontainers).

- Bench: Maven profile 'bench' includes the 'bench'
  JUnit tag (excluded by default).

- One task per prompt.

- Use Conventional Commits (`<type>: <summary>`). Keep the summary concise, natural and technically accurate.

- After each task, explain key design decisions in 5 bullets.

T1 requires Java 25. Use the Spring Boot-managed JUnit Jupiter version.

## Resolved Version 2 decisions

- T2–T14 use spring-boot-starter-test, org.junit.jupiter.api and the matching Boot-managed JUnit Platform.
- T2 and T4–T8 require lease_id, locked_until and locked_by all present for running jobs,
  including expired jobs awaiting sweep, and all null for every other status. started_at is execution metadata.
- T2 stores current-cycle attempts as int and lifetime totalAttempts and attemptNo as long.
  T4 increments both counters atomically on claim. T5/T7 write history only when execution ends.
  T8 replay resets attempts and preserves total_attempts, job ID, max_attempts, idempotency key and history.
- T4–T8 apply the operation-specific fencing rules above. T9–T11 exercise races.
- T5/T6 worker mutations lock the matching row before sampling clock_timestamp() once
  using dependent MATERIALIZED CTEs. Heartbeat remains one statement. Completion and
  failure share a transaction with history insertion. T7 sweep locks its selection
  and rechecks the observed lease and expiry. T10/T11 test late results.

See [the specification amendment](docs/spec-amendment.md).
