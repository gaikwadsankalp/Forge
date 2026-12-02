package com.forge.metrics;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@Component
public final class JobMetrics {
    private static final Logger log = LoggerFactory.getLogger(JobMetrics.class);
    private final Counter claimed;
    private final Counter expired;
    private final Counter lost;
    private final Map<String, Counter> outcomes;
    private final Timer duration;
    private final Timer latency;

    public JobMetrics(MeterRegistry registry) {
        claimed = registry.counter("forge.jobs.claimed");
        expired = registry.counter("forge.jobs.lease.expired");
        lost = registry.counter("forge.jobs.lease.lost");
        outcomes = Map.of("succeeded", registry.counter("forge.jobs.succeeded"),
                "failed_retry", registry.counter("forge.jobs.failed.retry"),
                "failed_dead", registry.counter("forge.jobs.failed.dead"));
        duration = registry.timer("forge.job.duration");
        latency = registry.timer("forge.claim.latency");
    }

    public <T> T timeClaim(Supplier<T> operation) {
        return latency.record(operation);
    }

    public void claimed(UUID job, String worker) {
        afterCommit(() -> {
            claimed.increment();
            event("claimed", job, worker);
        });
    }

    public void expired(UUID job, String worker) {
        afterCommit(() -> {
            expired.increment();
            event("lease_expired", job, worker);
        });
    }

    public void outcome(UUID job, String worker, String outcome, Duration elapsed) {
        afterCommit(() -> {
            outcomes.get(outcome).increment();
            // PostgreSQL wall time can move backward between claim and completion.
            if (elapsed != null && !elapsed.isNegative()) {
                duration.record(elapsed);
            }
            event(outcome, job, worker);
        });
    }

    public void lost(UUID job, UUID lease, String operation) {
        lost.increment();
        log.atWarn().addKeyValue("jobId", job).addKeyValue("leaseId", lease)
                .addKeyValue("operation", operation).log("Lease check rejected");
    }

    private static void event(String outcome, UUID job, String worker) {
        log.atDebug().addKeyValue("jobId", job).addKeyValue("workerId", worker)
                .addKeyValue("event", outcome).log("Job transition");
    }

    private static void afterCommit(Runnable event) {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    event.run();
                }
            });
        } else {
            event.run();
        }
    }
}
