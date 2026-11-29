package com.forge.integration;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import javax.sql.DataSource;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class SweepConcurrencyIT extends SweepTestSupport {
    @Autowired DataSource dataSource;

    @Test
    void skipsLockedOldestAndRecoversItAfterUnlock() throws Exception {
        var oldest = expired(2, 30);
        var next = expired(1, 15);
        try (var pool = Executors.newSingleThreadExecutor(); var blocker = dataSource.getConnection()) {
            blocker.setAutoCommit(false);
            try (var lock = blocker.prepareStatement("SELECT id FROM jobs WHERE id=? FOR UPDATE")) {
                lock.setObject(1, oldest.id());
                try (var row = lock.executeQuery()) {
                    assertThat(row.next()).isTrue();
                }
                assertThat(pool.submit(() -> jobs.sweepExpired(1)).get(3, TimeUnit.SECONDS)).isOne();
                assertThat(read(oldest)).isEqualTo(oldest);
                assertThat(jobs.findAttempts(oldest.id())).isEmpty();
                assertRecovery(next);
            } finally {
                blocker.rollback();
            }
        }
        assertThat(jobs.sweepExpired(1)).isOne();
        assertRecovery(oldest);
        assertRecovery(next);
    }

    @RepeatedTest(5)
    void competingSweepersDivideBatchWhileBothTransactionsHoldLocks() throws Exception {
        var rows = IntStream.range(0, 6).mapToObj(i -> expired(1 + i % 2, 10 + i)).toList();
        var barrier = new CyclicBarrier(2);
        record Batch(int pid, int recovered) {}
        Callable<Batch> sweep = () -> tx.execute(status -> {
            jdbc.sql("SET LOCAL lock_timeout='4s'").update();
            int pid = jdbc.sql("SELECT pg_backend_pid()").query(Integer.class).single();
            rendezvous(barrier);
            int recovered = jobs.sweepExpired(3);
            rendezvous(barrier); // Neither transaction can commit before both selections finish.
            return new Batch(pid, recovered);
        });
        try (var pool = Executors.newFixedThreadPool(2)) {
            var calls = pool.invokeAll(List.of(sweep, sweep), 12, TimeUnit.SECONDS);
            var first = calls.getFirst().get();
            var second = calls.getLast().get();
            assertThat(first.pid()).isNotEqualTo(second.pid());
            assertThat(List.of(first.recovered(), second.recovered())).containsExactly(3, 3);
            LoggerFactory.getLogger(getClass()).info("Concurrent sweep batches: {} and {}", first, second);
        }
        rows.forEach(this::assertRecovery);
        assertThat(jobs.sweepExpired(6)).isZero();
    }

    private static void rendezvous(CyclicBarrier barrier) {
        try {
            barrier.await(4, TimeUnit.SECONDS);
        } catch (Exception ex) {
            throw new AssertionError("Two database transactions did not rendezvous", ex);
        }
    }

    @RepeatedTest(5)
    void renewalProtectsRowPastOriginalDeadline() throws Exception {
        var job = running(2, Duration.ofSeconds(1));
        try (var other = Executors.newSingleThreadExecutor()) {
            tx.executeWithoutResult(status -> {
                assertThat(jobs.heartbeat(job.id(), job.leaseId(), LIVE)).isTrue();
                await().atMost(Duration.ofSeconds(4)).until(() -> !dbTime().isBefore(job.lockedUntil()));
                // Other connection still sees the expired original version, but must skip our lock.
                try {
                    assertThat(other.submit(() -> jobs.sweepExpired(1)).get(3, TimeUnit.SECONDS)).isZero();
                } catch (Exception ex) {
                    throw new AssertionError("Sweep did not skip the outstanding renewal", ex);
                }
            });
        }
        var renewed = read(job);
        assertThat(renewed.leaseId()).isEqualTo(job.leaseId());
        assertThat(dbTime()).isBetween(job.lockedUntil(), renewed.lockedUntil());
        assertThat(jobs.sweepExpired(1)).isZero();
        assertThat(read(job)).isEqualTo(renewed);
        assertThat(jobs.findAttempts(job.id())).isEmpty();
    }

    @RepeatedTest(5)
    void heartbeatWaitingOnRecoveryRejectsOldTokenAfterCommit() throws Exception {
        var job = expired(2, 15);
        try (var other = Executors.newSingleThreadExecutor()) {
            var waitingPid = new CompletableFuture<Integer>();
            var heartbeat = tx.execute(status -> {
                int blocker = jdbc.sql("SELECT pg_backend_pid()").query(Integer.class).single();
                assertThat(jobs.sweepExpired(1)).isOne();
                var pending = other.submit(() -> tx.execute(ignored -> {
                    jdbc.sql("SET LOCAL lock_timeout='8s'").update();
                    waitingPid.complete(jdbc.sql("SELECT pg_backend_pid()").query(Integer.class).single());
                    return jobs.heartbeat(job.id(), job.leaseId(), LIVE);
                }));
                await().atMost(Duration.ofSeconds(4)).until(() -> waitingPid.isDone() && jdbc.sql(
                        "SELECT :blocker=ANY(pg_blocking_pids(:pid))").param("blocker", blocker)
                        .param("pid", waitingPid.join()).query(Boolean.class).single());
                return pending;
            });
            assertThat(heartbeat.get(4, TimeUnit.SECONDS)).isFalse();
        }
        assertRecovery(job);
        assertOldTokenRejected(job);
        assertThat(jobs.sweepExpired(1)).isZero();
    }

    @Test
    void expiredWorkerOutcomesCannotPreventOrOverwriteRecoveryOrReclaim() {
        var job = expired(2, 15);
        assertOldTokenRejected(job);
        assertThat(jobs.sweepExpired(1)).isOne();
        assertRecovery(job);
        assertOldTokenRejected(job);
        var replacement = jobs.claimNext(job.queue(), "worker-b", LIVE).orElseThrow();
        assertThat(replacement.leaseId()).isNotEqualTo(job.leaseId());
        assertOldTokenRejected(job);
        assertThat(jobs.complete(job.id(), replacement.leaseId())).isTrue();
        var done = read(job);
        var history = jobs.findAttempts(job.id());
        assertThat(history).extracting("outcome").containsExactly("lease_expired", "succeeded");
        assertThat(jobs.sweepExpired(1)).isZero();
        assertThat(read(job)).isEqualTo(done);
        assertThat(jobs.findAttempts(job.id())).isEqualTo(history);
    }
}
