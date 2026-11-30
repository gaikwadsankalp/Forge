package com.forge.worker;

import com.forge.domain.Job;

final class RunningJob {
    final Job claim;
    final Thread thread;
    final long startedNanos = System.nanoTime();

    // The owning HeartbeatManager guards these transitions. Handlers can read lease loss directly.
    boolean handling = true;
    boolean interruptSent;
    boolean timedOut;
    volatile boolean lost;

    RunningJob(Job claim, Thread thread) {
        this.claim = claim;
        this.thread = thread;
    }

    boolean leaseLost() {
        return lost;
    }
}
