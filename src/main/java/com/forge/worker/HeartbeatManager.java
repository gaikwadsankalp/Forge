package com.forge.worker;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import com.forge.config.ForgeProperties;
import com.forge.reliability.FixedDelayTask;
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
    private final FixedDelayTask task = new FixedDelayTask("forge-heartbeat");

    public HeartbeatManager(JobRepository jobs, ForgeProperties config) {
        this.jobs = jobs;
        this.lease = config.lease();
    }

    void start() {
        task.start(lease.heartbeatInterval(), this::renewActive);
    }

    void stop() {
        task.stop();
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
