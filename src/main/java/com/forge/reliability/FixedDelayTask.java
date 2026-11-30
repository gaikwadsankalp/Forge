package com.forge.reliability;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** A worker-owned periodic task with its own platform thread. */
public final class FixedDelayTask {
    private final String name;
    private ScheduledExecutorService executor;
    private Thread thread;

    public FixedDelayTask(String name) {
        this.name = name;
    }

    public synchronized void start(Duration delay, Runnable task) {
        if (executor != null) {
            return;
        }
        executor = Executors.newSingleThreadScheduledExecutor(action -> {
            thread = Thread.ofPlatform().name(name).unstarted(action);
            return thread;
        });
        long nanos = TimeUnit.NANOSECONDS.convert(delay);
        executor.scheduleWithFixedDelay(task, nanos, nanos, TimeUnit.NANOSECONDS);
    }

    public synchronized Thread requestStop() {
        if (executor != null) {
            executor.shutdownNow();
        }
        return thread;
    }

    public synchronized void stop() {
        if (executor == null) {
            return;
        }
        requestStop();
        executor.close();
        // Executor termination can be signalled before its thread has returned from run().
        boolean interrupted = false;
        while (thread.isAlive()) {
            try {
                thread.join();
            } catch (InterruptedException ex) {
                interrupted = true;
            }
        }
        executor = null;
        thread = null;
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
