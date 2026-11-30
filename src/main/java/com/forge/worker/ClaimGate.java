package com.forge.worker;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** One generation per pool. A successful admission belongs to that loop until its transaction and job finish. */
final class ClaimGate {
    private final CountDownLatch closed = new CountDownLatch(1);

    boolean tryAdmit() {
        return closed.getCount() != 0;
    }

    void close() {
        closed.countDown();
    }

    void waitForWork(Duration delay) throws InterruptedException {
        closed.await(TimeUnit.NANOSECONDS.convert(delay), TimeUnit.NANOSECONDS);
    }
}
