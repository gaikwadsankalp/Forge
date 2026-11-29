package com.forge.worker;

import java.util.concurrent.atomic.AtomicReference;

import com.forge.domain.Job;

final class RunningJob {
    private enum State { ACTIVE, LOST, FINISHING }

    // The immutable claim carries the job ID, token, worker identity and database start time.
    final Job claim;
    final Thread thread;
    private final AtomicReference<State> state = new AtomicReference<>(State.ACTIVE);

    RunningJob(Job claim, Thread thread) {
        this.claim = claim;
        this.thread = thread;
    }

    boolean active() {
        return state.get() == State.ACTIVE;
    }

    boolean leaseLost() {
        return state.get() == State.LOST;
    }

    boolean confirmLoss() {
        return state.compareAndSet(State.ACTIVE, State.LOST);
    }

    // Once outcome processing begins, its own fenced write decides ownership.
    boolean beginOutcome() {
        return state.compareAndSet(State.ACTIVE, State.FINISHING);
    }
}
