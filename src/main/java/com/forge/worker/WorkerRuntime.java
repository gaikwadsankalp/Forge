package com.forge.worker;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.random.RandomGenerator;

import com.forge.config.ForgeProperties;
import com.forge.reliability.BackoffCalculator;
import com.forge.reliability.LeaseSweeper;
import com.forge.store.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.web.server.context.WebServerGracefulShutdownLifecycle;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

@Component
@ConditionalOnProperty(name = "forge.worker.enabled", havingValue = "true", matchIfMissing = true)
public final class WorkerRuntime implements SmartLifecycle {
    public static final Duration CLEANUP_TIMEOUT = Duration.ofSeconds(5);
    private static final Logger log = LoggerFactory.getLogger(WorkerRuntime.class);
    private final String threadPrefix = "forge-" + UUID.randomUUID() + "-worker-";
    private final List<Thread> threads = new CopyOnWriteArrayList<>();
    private final JobRepository jobs;
    private final ForgeProperties config;
    private final TransactionTemplate transaction;
    private final HeartbeatManager heartbeats;
    private final LeaseSweeper sweeper;
    private final JobExecutor executor;
    private final RandomGenerator random;
    private ClaimGate gate;
    private Shutdown shutdown;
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
        if (pool != null || !config.worker().enabled()) {
            return;
        }
        var worker = config.worker();
        var factory = Thread.ofPlatform().name(threadPrefix, 1).factory();
        pool = Executors.newFixedThreadPool(worker.concurrency(), action -> {
            Thread thread = factory.newThread(action);
            threads.add(thread);
            return thread;
        });
        gate = new ClaimGate();
        try {
            heartbeats.start();
            sweeper.start();
            for (int i = 0; i < worker.concurrency(); i++) {
                var idle = new IdleBackoff(worker.pollMin(), worker.pollMax(), random);
                pool.execute(new ClaimLoop(jobs, config, transaction, executor, idle, gate,
                        i % worker.queues().size()));
            }
        } catch (RuntimeException | Error ex) {
            beginShutdown();
            throw ex;
        }
    }

    @Override
    public void stop() {
        var operation = beginShutdown();
        if (operation != null) {
            operation.bounded.join();
            // A synchronous caller also observes the shutdown coordinator leaving run().
            boolean interrupted = false;
            long start = System.nanoTime();
            try {
                while (operation.coordinator.isAlive()) {
                    try {
                        if (!joinUntil(List.of(operation.coordinator), start, CLEANUP_TIMEOUT)) {
                            throw new IllegalStateException("Worker shutdown callback did not return");
                        }
                    } catch (InterruptedException ex) {
                        interrupted = true;
                    }
                }
            } finally {
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    @Override
    public void stop(Runnable callback) {
        var operation = beginShutdown();
        if (operation == null) {
            callback.run();
        } else {
            operation.terminated.thenRun(callback).exceptionally(ex -> {
                log.error("Worker shutdown callback failed", ex);
                return null;
            });
        }
    }

    private synchronized Shutdown beginShutdown() {
        if (pool == null || shutdown != null) {
            return shutdown;
        }
        long started = System.nanoTime();
        gate.close();
        pool.shutdown();
        var operation = new Shutdown();
        shutdown = operation;
        operation.coordinator = Thread.ofPlatform().daemon().name(threadPrefix + "shutdown").start(() -> drain(operation, started));
        return operation;
    }

    private void drain(Shutdown operation, long started) {
        try {
            var owned = new ArrayList<>(threads);
            if (!joinUntil(owned, started, config.worker().drainTimeout())) {
                heartbeats.forceShutdown();
            }
            long cleanupStarted = System.nanoTime();
            var heartbeatThread = heartbeats.requestStop();
            var sweeperThread = sweeper.requestStop();
            if (heartbeatThread != null) {
                owned.add(heartbeatThread);
            }
            if (sweeperThread != null) {
                owned.add(sweeperThread);
            }
            if (!joinUntil(owned, cleanupStarted, CLEANUP_TIMEOUT)) {
                var live = owned.stream().filter(Thread::isAlive).map(Thread::getName).toList();
                var failure = new IllegalStateException("Worker cleanup timed out waiting for " + live);
                log.error("{}", failure.getMessage());
                operation.bounded.completeExceptionally(failure);
                // Keep ownership and defer lifecycle callbacks until the last actual thread exits.
                for (Thread thread : owned) {
                    thread.join();
                }
            }
            heartbeats.stop();
            sweeper.stop();
            synchronized (this) {
                pool.close();
                threads.clear();
                pool = null;
                shutdown = null;
            }
            operation.bounded.complete(null);
            operation.terminated.complete(null);
        } catch (RuntimeException | InterruptedException ex) {
            log.error("Worker shutdown failed", ex);
            operation.bounded.completeExceptionally(ex);
            operation.terminated.completeExceptionally(ex);
        }
    }

    private static boolean joinUntil(List<Thread> threads, long started, Duration timeout) throws InterruptedException {
        long budget = TimeUnit.NANOSECONDS.convert(timeout);
        for (Thread thread : threads) {
            if (thread.isAlive()) {
                long left = budget - (System.nanoTime() - started);
                if (left <= 0 || !thread.join(Duration.ofNanos(left))) {
                    return false;
                }
            }
        }
        return true;
    }

    private static final class Shutdown {
        Thread coordinator;
        final CompletableFuture<Void> bounded = new CompletableFuture<>();
        final CompletableFuture<Void> terminated = new CompletableFuture<>();
    }

    @Override
    public synchronized boolean isRunning() {
        return pool != null;
    }

    @Override
    public int getPhase() {
        return WebServerGracefulShutdownLifecycle.SMART_LIFECYCLE_PHASE;
    }
}
