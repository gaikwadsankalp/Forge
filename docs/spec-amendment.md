# Forge Version 2 decisions for T2–T14

| Decision | Contract | Implementation tasks |
| --- | --- | --- |
| JUnit compatibility | Use Jupiter via `spring-boot-starter-test` and the matching Boot-managed Platform. T1 verified Jupiter and Platform 6.0.3 on Boot 4.0.10. | T2–T14 |
| Lease shape | A running row has a token, owner name and deadline, even after expiry until swept. Ready, succeeded and dead rows have all three null. `started_at` records execution metadata. | T2 constraint, T4–T8 transitions |
| Lifetime history | A claim increments `attempts` (current cycle, int) and `total_attempts` (lifetime, bigint) atomically. Handlers, exhaustion and jitter use the cycle count. Only an execution outcome writes history, keyed by job ID and lifetime `attempt_no` (bigint). Replay resets the cycle count, retaining job ID, lifetime count, maximum attempts, idempotency key and history. | T2 schema, T3 reads, T4 claim, T5/T7 history, T8 replay |
| Fencing | Claim locks a due ready row using SKIP LOCKED and installs a fresh token. Worker mutations match ID, running state, token and live deadline. Sweep locks expired running rows and rechecks the observed token and expiry. Replay updates only dead rows. The worker name is diagnostic. An unsuccessful mutation writes no dependent history. | T4–T8 implementation, T9–T11 race tests, T12 metrics |
| Expiry | Ownership ends at equality. Worker mutations lock the matching row in a MATERIALIZED CTE, then sample PostgreSQL `clock_timestamp()` once in a dependent MATERIALIZED CTE. Use `locked_until > decision_time` for worker writes. Sweep can select with `locked_until <= now()` and rechecks with `locked_until <= statement_timestamp()` in the subsequent update under lock. | T5–T7 implementation, T10–T11 verification |

Heartbeat stays a single statement. Completion, failure and sweep write the outcome in the transaction that transitions the row. T2 establishes the storage contract. Later tasks test competing claims and sweepers, stale tokens, expiry across lock waits, and replay across multiple retry cycles.
