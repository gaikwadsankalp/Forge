package com.forge.worker;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import com.forge.config.ForgeProperties;
import com.forge.store.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "forge.worker.enabled", havingValue = "true", matchIfMissing = true)
public class HeartbeatManager {
    private static final Logger log = LoggerFactory.getLogger(HeartbeatManager.class);
    private final Set<RunningJob> executions = ConcurrentHashMap.newKeySet();
    private final JobRepository jobs;
    private final ForgeProperties.Lease lease;
    private ScheduledExecutorService scheduler;

    public HeartbeatManager(JobRepository jobs, ForgeProperties config) {
        this.jobs = jobs;
        this.lease = config.lease();
    }

    synchronized void start() {
        if (scheduler != null) {
            return;
        }
        scheduler = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().name("forge-heartbeat").factory());
        long interval = TimeUnit.NANOSECONDS.convert(lease.heartbeatInterval());
        scheduler.scheduleWithFixedDelay(this::renewActive, interval, interval, TimeUnit.NANOSECONDS);
    }

    synchronized void stop() {
        if (scheduler != null) {
            scheduler.shutdownNow();
            scheduler.close();
            scheduler = null;
        }
    }

    void register(RunningJob execution) {
        executions.add(execution);
    }

    void deregister(RunningJob execution) {
        execution.beginOutcome();
        executions.remove(execution);
    }

    private void renewActive() {
        for (RunningJob execution : executions) {
            if (!execution.active()) {
                continue;
            }
            var claim = execution.claim;
            try {
                if (!jobs.heartbeat(claim.id(), claim.leaseId(), lease.duration()) && execution.confirmLoss()) {
                    log.warn("Lease lost: operation=heartbeat job={} worker={} lease={}",
                            claim.id(), claim.lockedBy(), claim.leaseId());
                }
            } catch (RuntimeException ex) {
                log.warn("Heartbeat failed for job={} worker={} lease={} ({})",
                        claim.id(), claim.lockedBy(), claim.leaseId(), ex.getClass().getSimpleName());
            }
        }
    }
}
