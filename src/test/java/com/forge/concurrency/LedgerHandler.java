package com.forge.concurrency;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import com.forge.worker.JobContext;
import com.forge.worker.JobHandler;
import org.springframework.transaction.support.TransactionSynchronizationManager;

final class LedgerHandler implements JobHandler {
    private final ExecutionLedger ledger;
    final Set<Thread> threads = ConcurrentHashMap.newKeySet();
    final CountDownLatch entered;
    final CountDownLatch release = new CountDownLatch(1);
    final AtomicReference<Throwable> failure = new AtomicReference<>();

    LedgerHandler(ExecutionLedger ledger, int participants) {
        this.ledger = ledger;
        entered = new CountDownLatch(participants);
    }

    @Override
    public String kind() {
        return "ledger";
    }

    @Override
    public void handle(JobContext ctx) throws Exception {
        try {
            if (TransactionSynchronizationManager.isActualTransactionActive()
                    || !TransactionSynchronizationManager.getResourceMap().isEmpty()) {
                throw new IllegalStateException("Worker retained a transaction or resource at handler entry");
            }
            long invocation = ledger.enter(ctx);
            try {
                threads.add(Thread.currentThread());
                entered.countDown();
                if (!release.await(45, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Initial execution barrier timed out");
                }
            } finally {
                ledger.exit(invocation);
            }
        } catch (Exception | Error ex) {
            failure.compareAndSet(null, ex);
            throw ex;
        }
    }
}
