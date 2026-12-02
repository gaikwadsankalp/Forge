# Forge architecture

The API and workers share one Spring Boot artifact and one PostgreSQL database. The API validates and enqueues requests. A partial unique index serializes competing inserts with the same queue and idempotency key. A duplicate caller receives the existing job. Flyway owns the job and attempt-history tables.

Each worker has a bounded pool of platform threads. A claim loop visits its configured queues in rotation and backs off after an empty pass. Each claim locks one due row with `SKIP LOCKED` and atomically installs a new UUID lease. The claim commits before the handler starts, releasing its database connection. One scheduler renews active leases and another recovers expired rows. PostgreSQL serializes competing state changes.

The Compose deployment runs an API JVM and two worker JVMs. The database stores queue-wide state. Each JVM records local meters. Web-enabled processes expose them through Actuator. The worker profile starts without a web server. See [delivery semantics](semantics.md) for recovery and replay.
