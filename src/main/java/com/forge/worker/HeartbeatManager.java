package com.forge.worker;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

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
    private final Map<Thread, RunningJob> current = new HashMap<>();
    private final JobRepository jobs;
    private final ForgeProperties.Lease lease;
    private final FixedDelayTask task = new FixedDelayTask("forge-heartbeat");
    private boolean forcing;

    public HeartbeatManager(JobRepository jobs, ForgeProperties config) {
        this.jobs = jobs;
        this.lease = config.lease();
    }

    void start() {
        synchronized (current) {
            forcing = false;
        }
        task.start(lease.heartbeatInterval(), this::renewActive);
    }

    Thread requestStop() {
        return task.requestStop();
    }

    void stop() {
        task.stop();
    }

    boolean register(RunningJob execution) {
        synchronized (current) {
            if (forcing) {
                return false;
            }
            if (current.putIfAbsent(execution.thread, execution) != null) {
                throw new IllegalStateException("Worker thread already has an execution");
            }
            return true;
        }
    }

    boolean beginOutcome(RunningJob execution) {
        synchronized (current) {
            if (!isHandling(execution)) {
                return false;
            }
            execution.handling = false;
            clearHandlerInterrupt(execution);
            return !execution.lost;
        }
    }

    void deregister(RunningJob execution) {
        synchronized (current) {
            if (current.remove(execution.thread, execution) && execution.handling) {
                execution.handling = false;
                clearHandlerInterrupt(execution);
            }
        }
    }

    private void clearHandlerInterrupt(RunningJob execution) {
        if (execution.interruptSent && Thread.currentThread() == execution.thread) {
            Thread.interrupted();
        }
    }

    private boolean isHandling(RunningJob execution) {
        return current.get(execution.thread) == execution && execution.handling;
    }

    private void renewActive() {
        List<RunningJob> snapshot;
        synchronized (current) {
            snapshot = List.copyOf(current.values());
        }
        for (var execution : snapshot) {
            heartbeat(execution, System.nanoTime());
        }
    }

    void heartbeat(RunningJob execution, long nowNanos) {
        if (nowNanos - execution.startedNanos >= TimeUnit.NANOSECONDS.convert(lease.maxRuntime())) {
            if (interruptIfCurrent(execution, true)) {
                log.warn("Maximum runtime reached: job={} worker={} lease={}", execution.claim.id(),
                        execution.claim.lockedBy(), execution.claim.leaseId());
            }
            return;
        }
        synchronized (current) {
            if (forcing || !isHandling(execution) || execution.lost || execution.timedOut) {
                return;
            }
        }
        var claim = execution.claim;
        try {
            if (!jobs.heartbeat(claim.id(), claim.leaseId(), lease.duration()) && confirmLoss(execution)) {
                log.warn("Lease lost: operation=heartbeat job={} worker={} lease={}",
                        claim.id(), claim.lockedBy(), claim.leaseId());
            }
        } catch (RuntimeException ex) {
            log.warn("Heartbeat failed for job={} worker={} lease={} ({})",
                    claim.id(), claim.lockedBy(), claim.leaseId(), ex.getClass().getSimpleName());
        }
    }

    private boolean confirmLoss(RunningJob execution) {
        synchronized (current) {
            if (!isHandling(execution) || execution.lost) {
                return false;
            }
            execution.lost = true;
            return true;
        }
    }

    void forceShutdown() {
        synchronized (current) {
            if (forcing) {
                return;
            }
            forcing = true;
            for (var execution : current.values()) {
                interruptIfCurrent(execution, false);
            }
        }
    }

    // The final identity check and delivery share the lock with registration, outcome entry and removal.
    boolean interruptIfCurrent(RunningJob expected, boolean timeout) {
        synchronized (current) {
            if (!isHandling(expected) || (timeout && (expected.timedOut || forcing))) {
                return false;
            }
            if (timeout) {
                expected.timedOut = true;
            }
            expected.interruptSent = true;
            expected.thread.interrupt();
            return true;
        }
    }
}
