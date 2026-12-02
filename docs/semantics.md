# Delivery and recovery

Forge delivers jobs at least once. A crash between an external side effect and a committed job outcome can cause another invocation. Use the stable job ID as an external idempotency key when the downstream service supports one.

Every claim receives a fresh lease UUID. Worker updates lock the matching running row before sampling PostgreSQL time. A deadline equal to that timestamp has expired. A rejected heartbeat stops renewal for that execution. A rejected result writes no history.

Completion, failure and recovery write history in the same transaction as the associated state change. Retryable handler failures schedule a new attempt with capped exponential full jitter. Permanent and exhausted failures become dead. The sweeper recovers expired leases even when their process has disappeared. Replay preserves the job ID and lifetime history and resets the current retry budget.

During shutdown the claim gate closes first. Heartbeats continue during the drain budget. Handlers can cooperate with interruption, and outstanding leases remain recoverable after process exit.
