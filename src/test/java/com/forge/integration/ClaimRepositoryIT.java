package com.forge.integration;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import com.forge.domain.EnqueueCommand;
import com.forge.domain.Job;
import com.forge.domain.JobStatus;
import com.forge.reliability.LeaseSweeper;
import com.forge.store.JobRepository;
import com.forge.worker.WorkerRuntime;
import com.forge.worker.HeartbeatManager;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationContext;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;

class ClaimRepositoryIT extends AbstractPostgresIT {
    private static final Duration LEASE = Duration.ofMillis(30_125);
    private final String queue = "claim-" + UUID.randomUUID();
    @Autowired JobRepository jobs;
    @Autowired JdbcClient jdbc;
    @Autowired TransactionTemplate tx;

    private Job insert(int priority, Instant due, int maxAttempts) {
        return jobs.insert(new EnqueueCommand(queue, "echo", "{}", priority, due, maxAttempts, null));
    }

    private Job claim() {
        return jobs.claimNext(queue, "worker-a", LEASE).orElseThrow();
    }

    @Test
    void disabledWorkerIsAbsent(@Autowired ApplicationContext context) {
        assertThat(context.getBeansOfType(WorkerRuntime.class)).isEmpty();
        assertThat(context.getBeansOfType(HeartbeatManager.class)).isEmpty();
        assertThat(context.getBeansOfType(LeaseSweeper.class)).isEmpty();
    }

    @Test
    void claimsOnlyDueReadyRowsInSelectedQueue() {
        var due = insert(0, Instant.EPOCH, 1);
        jdbc.sql("""
                INSERT INTO jobs(queue, kind, status, run_at)
                VALUES (:q, 'echo', 'succeeded', now()), (:q, 'echo', 'dead', now()),
                       (:q, 'echo', 'ready', now() + interval '1 day'),
                       (:other, 'echo', 'ready', now())
                """).param("q", queue).param("other", queue + "-other").update();
        assertThat(claim().id()).isEqualTo(due.id());
        assertThat(jobs.claimNext(queue, "worker-b", LEASE)).isEmpty();
        assertThat(jobs.claimNext(queue + "-empty", "worker-b", LEASE)).isEmpty();
    }

    @Test
    void ordersByPriorityThenDueTimeThenPostgresUuidOrder() {
        var low = insert(1, Instant.EPOCH, 1);
        var latest = insert(5, Instant.EPOCH.plusSeconds(1), 1);
        var ties = List.of(insert(5, Instant.EPOCH, 1).id(), insert(5, Instant.EPOCH, 1).id()).stream()
                .sorted((a, b) -> a.toString().compareTo(b.toString())).toList();
        assertThat(List.of(claim().id(), claim().id(), claim().id(), claim().id()))
                .containsExactly(ties.getFirst(), ties.getLast(), latest.id(), low.id());
    }

    @Test
    void rollsBackClaimAndBothCounters() {
        var initial = insert(0, null, 3);
        Job rolledBack = tx.execute(status -> {
            var job = claim();
            status.setRollbackOnly();
            return job;
        });
        assertThat(jobs.findById(initial.id())).contains(initial);
        var persisted = claim();
        assertThat(persisted).isEqualTo(jobs.findById(initial.id()).orElseThrow());
        assertThat(persisted.status()).isEqualTo(JobStatus.RUNNING);
        assertThat(persisted.leaseId()).isNotNull().isNotEqualTo(rolledBack.leaseId());
        assertThat(persisted.lockedBy()).isEqualTo("worker-a");
        assertThat(persisted.startedAt()).isAfterOrEqualTo(initial.createdAt());
        assertThat(persisted.updatedAt()).isEqualTo(persisted.startedAt());
        assertThat(persisted.lockedUntil()).isEqualTo(persisted.startedAt().plus(LEASE));
        assertThat(persisted.attempts()).isOne();
        assertThat(persisted.totalAttempts()).isOne();
        assertThat(jobs.findAttempts(persisted.id())).isEmpty();
    }

    @RepeatedTest(5)
    void simultaneousTransactionsClaimOneJobOnce() throws Exception {
        var job = insert(0, null, 1);
        var start = new CyclicBarrier(8);
        List<Callable<Boolean>> calls = IntStream.range(0, 8).mapToObj(i -> (Callable<Boolean>) () -> {
            start.await(8, TimeUnit.SECONDS);
            return tx.execute(status -> jobs.claimNext(queue, "worker-" + i, LEASE).isPresent());
        }).toList();
        var pool = Executors.newFixedThreadPool(calls.size());
        int winners = 0;
        try {
            for (var result : pool.invokeAll(calls, 15, TimeUnit.SECONDS)) {
                if (result.get()) {
                    winners++;
                }
            }
        } finally {
            pool.shutdownNow();
        }
        assertThat(winners).isOne();
        var persisted = jobs.findById(job.id()).orElseThrow();
        assertThat(persisted.attempts()).isOne();
        assertThat(persisted.totalAttempts()).isOne();
    }

    @Test
    void skipsLockedHeadWithoutWaitingForRelease() throws Exception {
        var head = insert(9, null, 1);
        var next = insert(1, null, 1);
        try (var pool = Executors.newSingleThreadExecutor()) {
            tx.executeWithoutResult(status -> {
                jdbc.sql("SELECT id FROM jobs WHERE id=:id FOR UPDATE").param("id", head.id()).query(UUID.class).single();
                var other = pool.submit(() -> tx.execute(ignored -> claim()));
                try {
                    assertThat(other.get(5, TimeUnit.SECONDS).id()).isEqualTo(next.id());
                } catch (Exception e) {
                    throw new AssertionError("Second connection could not claim while the head was locked", e);
                }
            });
        }
        assertThat(claim().id()).isEqualTo(head.id());
    }

    @Test
    void guardsBothTransitionsAndClearsRetryMetadataOnSuccess() {
        var initial = insert(0, null, 2);
        var first = claim();
        var wrong = UUID.randomUUID();
        assertThat(jobs.complete(initial.id(), wrong)).isFalse();
        assertThat(jobs.fail(initial.id(), wrong, "wrong", Duration.ZERO, false)).isFalse();
        assertThat(jobs.fail(initial.id(), first.leaseId(), "temporary", Duration.ZERO, false)).isTrue();
        var ready = jobs.findById(initial.id()).orElseThrow();
        assertThat(ready.status()).isEqualTo(JobStatus.READY);
        assertThat(ready.lastError()).isEqualTo("temporary");
        assertThat(ready.runAt()).isEqualTo(ready.updatedAt());
        assertThat(ready.finishedAt()).isNull();
        assertCleared(ready);
        var second = claim();
        assertThat(second.leaseId()).isNotEqualTo(first.leaseId());
        assertThat(jobs.complete(initial.id(), first.leaseId())).isFalse();
        assertThat(jobs.complete(initial.id(), second.leaseId())).isTrue();
        var result = jobs.findById(initial.id()).orElseThrow();
        assertThat(result.status()).isEqualTo(JobStatus.SUCCEEDED);
        assertThat(result.finishedAt()).isNotNull().isEqualTo(result.updatedAt());
        assertThat(result.lastError()).isNull();
        assertCleared(result);
        assertThat(jobs.findAttempts(initial.id())).extracting("outcome").containsExactly("failed_retry", "succeeded");
    }

    @Test
    void expiredOwnerCannotCompleteOrFailBeforeSweep() {
        insert(0, null, 1);
        var job = claim();
        jdbc.sql("UPDATE jobs SET locked_until=now() WHERE id=:id").param("id", job.id()).update();
        assertThat(jobs.complete(job.id(), job.leaseId())).isFalse();
        assertThat(jobs.fail(job.id(), job.leaseId(), "late", Duration.ZERO, false)).isFalse();
        assertThat(jobs.findById(job.id()).orElseThrow().status()).isEqualTo(JobStatus.RUNNING);
        assertThat(jobs.findAttempts(job.id())).isEmpty();
    }

    private static void assertCleared(Job job) {
        assertThat(job.leaseId()).isNull();
        assertThat(job.lockedBy()).isNull();
        assertThat(job.lockedUntil()).isNull();
    }
}
