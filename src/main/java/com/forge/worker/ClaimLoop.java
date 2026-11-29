package com.forge.worker;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import com.forge.config.ForgeProperties;
import com.forge.domain.Job;
import com.forge.reliability.BackoffCalculator;
import com.forge.reliability.LeaseSweeper;
import com.forge.store.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

@Component
@ConditionalOnProperty(name = "forge.worker.enabled", havingValue = "true", matchIfMissing = true)
public class ClaimLoop implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(ClaimLoop.class);
    private final String workerId = "forge-" + UUID.randomUUID();
    private final JobRepository jobs;
    private final List<JobHandler> handlers;
    private final ForgeProperties config;
    private final HeartbeatManager heartbeats;
    private final LeaseSweeper sweeper;
    private final BackoffCalculator backoff;
    private final TransactionTemplate claimTransaction;
    private volatile boolean running;
    private Thread thread;

    public ClaimLoop(JobRepository jobs, List<JobHandler> handlers, ForgeProperties config,
                     PlatformTransactionManager transactions, HeartbeatManager heartbeats, LeaseSweeper sweeper,
                     BackoffCalculator backoff) {
        this.jobs = jobs;
        this.heartbeats = heartbeats;
        this.sweeper = sweeper;
        this.backoff = backoff;
        this.handlers = List.copyOf(handlers);
        this.config = config;
        this.claimTransaction = new TransactionTemplate(transactions);
        this.claimTransaction.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        heartbeats.start();
        sweeper.start();
        running = true;
        thread = Thread.ofPlatform().name(workerId).start(this::poll);
    }

    @Override
    public synchronized void stop() {
        running = false;
        if (thread == null) {
            return;
        }
        thread.interrupt();
        boolean interrupted = false;
        while (thread.isAlive()) {
            try {
                thread.join();
            } catch (InterruptedException ex) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    private void poll() {
        try {
            while (running) {
                boolean worked = false;
                try {
                    for (String queue : config.worker().queues()) {
                        if (!running || Thread.currentThread().isInterrupted()) {
                            return;
                        }
                        var claimed = claimTransaction.execute(status ->
                                jobs.claimNext(queue, workerId, config.lease().duration()));
                        if (claimed.isPresent()) {
                            execute(claimed.get());
                            worked = true;
                        }
                    }
                } catch (RuntimeException ex) {
                    log.warn("Worker {} repository operation failed ({})", workerId, ex.getClass().getSimpleName());
                    worked = false;
                }
                if (!worked && running) {
                    Thread.sleep(config.worker().pollMin());
                }
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        } finally {
            sweeper.stop();
            heartbeats.stop();
            running = false;
        }
    }

    private void execute(Job job) throws InterruptedException {
        var execution = new RunningJob(job, Thread.currentThread());
        heartbeats.register(execution);
        try {
            handle(job, execution);
        } finally {
            heartbeats.deregister(execution);
        }
    }

    private void handle(Job job, RunningJob execution) throws InterruptedException {
        var context = new JobContext(job.id(), job.kind(), job.payloadJson(), job.attempts(),
                job.leaseId(), execution::leaseLost);
        try {
            var handler = handlers.stream().filter(h -> h.kind().equals(job.kind())).findFirst()
                    .orElseThrow(() -> new PermanentJobException("Unknown handler kind"));
            handler.handle(context);
        } catch (InterruptedException ex) {
            try {
                recordFailure(job, execution, "Handler interrupted", false);
            } finally {
                Thread.currentThread().interrupt();
            }
            throw ex;
        } catch (Exception ex) {
            String error = ex.getMessage() == null ? ex.getClass().getSimpleName() : ex.getMessage();
            recordFailure(job, execution, error, ex instanceof PermanentJobException);
            return;
        }
        if (execution.beginOutcome() && !jobs.complete(job.id(), job.leaseId())) {
            logLeaseLoss(job, "complete");
        }
    }

    private void recordFailure(Job job, RunningJob execution, String error, boolean permanent) {
        if (!execution.beginOutcome()) {
            return;
        }
        log.warn("Handler failed for job {} on attempt {}", job.id(), job.attempts());
        Duration delay = !permanent && job.attempts() < job.maxAttempts() ? backoff.delay(job.attempts()) : Duration.ZERO;
        if (!jobs.fail(job.id(), job.leaseId(), error, delay, permanent)) {
            logLeaseLoss(job, "fail");
        }
    }

    private void logLeaseLoss(Job job, String operation) {
        log.warn("Lease lost: operation={} job={} worker={} lease={}", operation, job.id(), workerId, job.leaseId());
    }
}
