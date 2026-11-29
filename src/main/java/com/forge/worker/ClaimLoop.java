package com.forge.worker;

import java.util.function.BooleanSupplier;

import com.forge.config.ForgeProperties;
import com.forge.store.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.support.TransactionTemplate;

public final class ClaimLoop implements Runnable {
    private static final Logger log = LoggerFactory.getLogger(ClaimLoop.class);
    private final JobRepository jobs;
    private final ForgeProperties config;
    private final TransactionTemplate transaction;
    private final JobExecutor executor;
    private final IdleBackoff idle;
    private final BooleanSupplier running;
    private int nextQueue;

    ClaimLoop(JobRepository jobs, ForgeProperties config, TransactionTemplate transaction, JobExecutor executor,
              IdleBackoff idle, BooleanSupplier running, int startIndex) {
        this.jobs = jobs;
        this.config = config;
        this.transaction = transaction;
        this.executor = executor;
        this.idle = idle;
        this.running = running;
        this.nextQueue = startIndex;
    }

    @Override
    public void run() {
        String workerId = Thread.currentThread().getName();
        while (running.getAsBoolean()) {
            try {
                boolean claimed = false;
                try {
                    claimed = pollPass(workerId);
                } catch (RuntimeException ex) {
                    log.warn("Worker {} repository operation failed ({})", workerId, ex.getClass().getSimpleName());
                }
                if (!claimed && running.getAsBoolean()) {
                    Thread.sleep(idle.nextDelay());
                }
            } catch (InterruptedException ex) {
                if (!running.getAsBoolean()) {
                    Thread.currentThread().interrupt();
                    return;
                }
                // A handler can signal interruption independently of runtime shutdown.
                Thread.interrupted();
            }
        }
    }

    private boolean pollPass(String workerId) throws InterruptedException {
        var queues = config.worker().queues();
        for (int i = 0; i < queues.size() && running.getAsBoolean(); i++) {
            String queue = queues.get(nextQueue);
            nextQueue = (nextQueue + 1) % queues.size();
            var job = transaction.execute(tx -> jobs.claimNext(queue, workerId, config.lease().duration()));
            if (job.isPresent()) {
                idle.reset();
                executor.execute(job.get());
                return true;
            }
        }
        return false;
    }
}
