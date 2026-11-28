# AGENTS.md — Forge

Stack: Java 25 (21 fallback), Spring Boot 4.0.x, Maven wrapper,
PostgreSQL 16+, Flyway, JdbcClient, JUnit 5, AssertJ, Awaitility,
Testcontainers.

- This is Spring Boot 4 / Spring Framework 7.
  Jackson 3 packages are tools.jackson.*;
  never import com.fasterxml.jackson.databind.
  Do not rely on Boot 3 APIs from memory;
  use the starters Spring Initializr generates for 4.0.x.

- No JPA/Hibernate, no Lombok, no new dependencies without asking.

- SQL only inside JdbcJobRepository.
  Lease logic uses SQL now(), never JVM time.

- Never hold a connection or transaction while a handler runs.

- Use TransactionTemplate inside worker classes;
  @Transactional only on service methods called from other beans.

- Every state-transition UPDATE has:
  WHERE id=? AND lease_id=? AND status='running'.

- Inject Clock and RandomGenerator.

- Tests: ./mvnw test
  (Docker required for Testcontainers).

- Bench: Maven profile 'bench' includes the 'bench'
  JUnit tag (excluded by default).

- One task per prompt.

- Commit message: "T<n>: <summary>".

- After each task, explain key design decisions in 5 bullets.

T1 requires Java 25. Use the Spring Boot-managed JUnit Jupiter version.

## Pending clarifications

1. Spring Boot 4 managed JUnit version compatibility.
2. Lease CHECK constraint completeness.
3. Lease-expiry guards for heartbeat and completion.
4. Fencing exceptions for claim and replay operations.
5. Dead-letter replay versus unique attempt-history numbering.

The state-transition rule applies to the relevant running-job transitions; its precise exceptions remain pending clarification.
