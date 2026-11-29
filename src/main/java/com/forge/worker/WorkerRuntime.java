package com.forge.worker;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.random.RandomGenerator;

import com.forge.config.ForgeProperties;
import com.forge.reliability.BackoffCalculator;
import com.forge.reliability.LeaseSweeper;
import com.forge.store.JobRepository;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

@Component
@ConditionalOnProperty(name = "forge.worker.enabled", havingValue = "true", matchIfMissing = true)
public final class WorkerRuntime implements SmartLifecycle {
    private final String threadPrefix = "forge-" + UUID.randomUUID() + "-worker-";
    private final List<Thread> threads = new CopyOnWriteArrayList<>();
    private final JobRepository jobs;
    private final ForgeProperties config;
    private final TransactionTemplate transaction;
    private final HeartbeatManager heartbeats;
    private final LeaseSweeper sweeper;
    private final JobExecutor executor;
    private final RandomGenerator random;
    private volatile boolean running;
    private ExecutorService pool;

    public WorkerRuntime(JobRepository jobs, ForgeProperties config, PlatformTransactionManager transactions,
                         HandlerRegistry handlers, HeartbeatManager heartbeats, LeaseSweeper sweeper,
                         BackoffCalculator backoff, RandomGenerator random) {
        this.jobs = jobs;
        this.config = config;
        this.heartbeats = heartbeats;
        this.sweeper = sweeper;
        this.executor = new JobExecutor(jobs, handlers, heartbeats, backoff);
        this.random = random;
        transaction = new TransactionTemplate(transactions);
        transaction.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
    }

    @Override
    public synchronized void start() {
        if (running || !config.worker().enabled()) {
            return;
        }
        var worker = config.worker();
        var factory = Thread.ofPlatform().name(threadPrefix, 1).factory();
        pool = Executors.newFixedThreadPool(worker.concurrency(), action -> {
            Thread thread = factory.newThread(action);
            threads.add(thread);
            return thread;
        });
        try {
            heartbeats.start();
            sweeper.start();
            running = true;
            for (int i = 0; i < worker.concurrency(); i++) {
                var idle = new IdleBackoff(worker.pollMin(), worker.pollMax(), random);
                pool.execute(new ClaimLoop(jobs, config, transaction, executor, idle, this::isRunning,
                        i % worker.queues().size()));
            }
        } catch (RuntimeException | Error ex) {
            stop();
            throw ex;
        }
    }

    @Override
    public synchronized void stop() {
        if (pool == null) {
            return;
        }
        running = false;
        pool.shutdownNow();
        pool.close();
        boolean interrupted = false;
        for (Thread thread : threads) {
            while (thread.isAlive()) {
                try {
                    thread.join();
                } catch (InterruptedException ex) {
                    interrupted = true;
                }
            }
        }
        threads.clear();
        pool = null;
        sweeper.stop();
        heartbeats.stop();
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
