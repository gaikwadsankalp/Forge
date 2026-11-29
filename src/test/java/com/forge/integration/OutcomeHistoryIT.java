package com.forge.integration;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import javax.sql.DataSource;
import com.forge.domain.EnqueueCommand;
import com.forge.domain.Job;
import com.forge.domain.JobAttempt;
import com.forge.domain.JobStatus;
import com.forge.store.JobRepository;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestReporter;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class OutcomeHistoryIT extends AbstractPostgresIT {
    private final String queue = "outcome-" + UUID.randomUUID();
    @Autowired JobRepository jobs;
    @Autowired JdbcClient jdbc;
    @Autowired TransactionTemplate tx;
    @Autowired DataSource dataSource;

    private Job ready(int max) {
        return jobs.insert(new EnqueueCommand(queue, "echo", "{}", 0, null, max, null));
    }

    private Job claim(Duration lease) {
        return jobs.claimNext(queue, "same-worker", lease).orElseThrow();
    }

    private Job running(int max) {
        String isolated = "running-" + UUID.randomUUID();
        jobs.insert(new EnqueueCommand(isolated, "echo", "{}", 0, null, max, null));
        return jobs.claimNext(isolated, "same-worker", Duration.ofMinutes(2)).orElseThrow();
    }

    private boolean finish(UUID id, UUID lease, boolean complete) {
        return complete ? jobs.complete(id, lease) : jobs.fail(id, lease, "handler error", Duration.ZERO, false);
    }

    private void checkOutcome(Job claim, JobStatus expected, String outcome, String error) {
        Job job = jobs.findById(claim.id()).orElseThrow();
        assertThat(job.status()).isEqualTo(expected);
        assertThat(job.attempts()).isEqualTo(claim.attempts());
        assertThat(job.totalAttempts()).isEqualTo(claim.totalAttempts());
        assertThat(job.lastError()).isEqualTo(error);
        assertThat(job.leaseId()).isNull();
        assertThat(job.lockedBy()).isNull();
        assertThat(job.lockedUntil()).isNull();
        JobAttempt attempt = jobs.findAttempts(job.id()).getLast();
        assertThat(attempt.jobId()).isEqualTo(claim.id());
        assertThat(attempt.attemptNo()).isEqualTo(claim.totalAttempts());
        assertThat(attempt.workerId()).isEqualTo(claim.lockedBy());
        assertThat(attempt.startedAt()).isEqualTo(claim.startedAt());
        assertThat(attempt.finishedAt()).isEqualTo(job.updatedAt());
        assertThat(attempt.outcome()).isEqualTo(outcome);
        assertThat(attempt.error()).isEqualTo(error);
        if (expected == JobStatus.READY) {
            assertThat(job.runAt()).isEqualTo(attempt.finishedAt());
            assertThat(job.finishedAt()).isNull();
        } else {
            assertThat(job.finishedAt()).isEqualTo(attempt.finishedAt());
        }
    }

    private void assertRejected(UUID id, UUID lease, boolean complete) {
        var before = jobs.findById(id);
        var history = jobs.findAttempts(id);
        assertThat(finish(id, lease, complete)).isFalse();
        assertThat(jobs.findById(id)).isEqualTo(before);
        assertThat(jobs.findAttempts(id)).isEqualTo(history);
    }

    private void rejectBoth(UUID id, UUID lease) {
        assertRejected(id, lease, true);
        assertRejected(id, lease, false);
    }

    @Test
    void rejectsStaleTokensAcrossSuccessiveClaimsAndStateChanges() {
        var initial = ready(3);
        rejectBoth(UUID.randomUUID(), UUID.randomUUID());
        rejectBoth(initial.id(), UUID.randomUUID());
        var first = claim(Duration.ofMinutes(2));
        rejectBoth(first.id(), UUID.randomUUID());
        assertThat(jobs.fail(first.id(), first.leaseId(), "retry", Duration.ZERO, false)).isTrue();
        checkOutcome(first, JobStatus.READY, "failed_retry", "retry");
        var firstHistory = jobs.findAttempts(first.id());
        assertThat(firstHistory).hasSize(1);
        rejectBoth(first.id(), first.leaseId());

        var second = claim(Duration.ofMinutes(2));
        assertThat(second.lockedBy()).isEqualTo(first.lockedBy());
        assertThat(second.leaseId()).isNotEqualTo(first.leaseId());
        assertThat(jobs.findAttempts(second.id())).isEqualTo(firstHistory);
        rejectBoth(second.id(), first.leaseId());
        assertThat(jobs.complete(second.id(), second.leaseId())).isTrue();
        checkOutcome(second, JobStatus.SUCCEEDED, "succeeded", null);
        assertThat(jobs.findAttempts(second.id())).extracting(JobAttempt::attemptNo).containsExactly(1L, 2L);
        rejectBoth(second.id(), second.leaseId());

        var last = running(1);
        assertThat(jobs.fail(last.id(), last.leaseId(), "exhausted", Duration.ZERO, false)).isTrue();
        checkOutcome(last, JobStatus.DEAD, "failed_dead", "exhausted");
        assertThat(jobs.findAttempts(last.id())).hasSize(1);
        rejectBoth(last.id(), last.leaseId());
    }

    @Test
    void recordsFullLifetimeNumber() {
        var job = running(2);
        jdbc.sql("UPDATE jobs SET total_attempts=3000000000 WHERE id=:id").param("id", job.id()).update();
        var owned = jobs.findById(job.id()).orElseThrow();
        assertThat(owned.attempts()).isOne();
        assertThat(jobs.complete(owned.id(), owned.leaseId())).isTrue();
        checkOutcome(owned, JobStatus.SUCCEEDED, "succeeded", null);
        assertThat(jobs.findAttempts(job.id())).extracting(JobAttempt::attemptNo).containsExactly(3_000_000_000L);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void rejectsExpiredUnsweptLease(boolean complete) {
        var job = running(2);
        jdbc.sql("UPDATE jobs SET locked_until=clock_timestamp() WHERE id=:id").param("id", job.id()).update();
        assertRejected(job.id(), job.leaseId(), complete);
        assertThat(jobs.findAttempts(job.id())).isEmpty();
    }

    @Test
    void equalityBelongsToExpiry() {
        var flags = jdbc.sql("""
                WITH instant AS MATERIALIZED (SELECT clock_timestamp() AS t)
                SELECT t > t AS live, t <= t AS expired FROM instant
                """).query((r, i) -> List.of(r.getBoolean("live"), r.getBoolean("expired"))).single();
        assertThat(flags).containsExactly(false, true);
    }

    @ParameterizedTest
    @ValueSource(strings = {"succeeded", "failed_retry", "failed_dead"})
    void conflictingHistoryRollsBackEntireOutcome(String outcome) {
        var job = running(outcome.equals("failed_dead") ? 1 : 2);
        boolean complete = outcome.equals("succeeded");
        jdbc.sql("""
                INSERT INTO job_attempts(job_id,attempt_no,outcome,worker_id)
                VALUES (:id,:number,'succeeded','conflict-fixture')
                """).param("id", job.id()).param("number", job.totalAttempts()).update();
        var original = jobs.findAttempts(job.id());
        assertThat(original).hasSize(1);
        assertThatThrownBy(() -> finish(job.id(), job.leaseId(), complete)).isInstanceOf(DuplicateKeyException.class);
        assertThat(jobs.findById(job.id())).contains(job);
        assertThat(jobs.findAttempts(job.id())).isEqualTo(original);
        jdbc.sql("DELETE FROM job_attempts WHERE id=:id").param("id", original.getFirst().id()).update();
        assertThat(finish(job.id(), job.leaseId(), complete)).isTrue();
        JobStatus expected = switch (outcome) {
            case "succeeded" -> JobStatus.SUCCEEDED;
            case "failed_retry" -> JobStatus.READY;
            default -> JobStatus.DEAD;
        };
        checkOutcome(job, expected, outcome, complete ? null : "handler error");
        assertThat(jobs.findAttempts(job.id())).hasSize(1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"complete", "fail", "heartbeat"})
    void lockWaitCrossingExpiryRejectsWorkerWrite(String operation) throws Exception {
        ready(2);
        try (var pool = Executors.newSingleThreadExecutor(); var blocker = dataSource.getConnection()) {
            var job = claim(Duration.ofSeconds(3));
            var waitingPid = new CompletableFuture<Integer>();
            blocker.setAutoCommit(false);
            try (var lock = blocker.prepareStatement("SELECT pg_backend_pid() FROM jobs WHERE id=? FOR UPDATE")) {
                lock.setObject(1, job.id());
                int blockingPid;
                try (var row = lock.executeQuery()) {
                    assertThat(row.next()).isTrue();
                    blockingPid = row.getInt(1);
                }
                var result = pool.submit(() -> tx.execute(status -> {
                    jdbc.sql("SET LOCAL lock_timeout='10s'").update();
                    waitingPid.complete(jdbc.sql("SELECT pg_backend_pid()").query(Integer.class).single());
                    return operation.equals("heartbeat") ? jobs.heartbeat(job.id(), job.leaseId(), Duration.ofSeconds(3))
                            : finish(job.id(), job.leaseId(), operation.equals("complete"));
                }));
                int waiter = waitingPid.get(3, TimeUnit.SECONDS);
                assertThat(waiter).isNotEqualTo(blockingPid);
                // Observer uses a third connection, with a fresh statistics snapshot on each poll.
                await().atMost(Duration.ofSeconds(3)).until(() -> jdbc.sql("""
                        SELECT EXISTS (SELECT 1 FROM pg_stat_activity a, jobs j
                        WHERE a.pid=:waiter AND a.wait_event_type='Lock'
                          AND :blocker=ANY(pg_blocking_pids(a.pid)) AND j.id=:id
                          AND a.query_start < j.locked_until AND clock_timestamp() < j.locked_until)
                        """).param("waiter", waiter).param("blocker", blockingPid).param("id", job.id())
                        .query(Boolean.class).single());
                await().atMost(Duration.ofSeconds(5)).until(() -> jdbc.sql("""
                        SELECT locked_until <= clock_timestamp() FROM jobs WHERE id=:id
                        """).param("id", job.id()).query(Boolean.class).single());
                var releaseTime = jdbc.sql("SELECT clock_timestamp()").query(java.time.OffsetDateTime.class).single();
                org.slf4j.LoggerFactory.getLogger(getClass()).info(
                        "Observed live lock wait: operation={} blocker={} waiter={} deadline={} releaseAfter={}",
                        operation, blockingPid, waiter, job.lockedUntil(), releaseTime);
                blocker.rollback();
                assertThat(result.get(3, TimeUnit.SECONDS)).isFalse();
                assertThat(jobs.findById(job.id())).contains(job);
                assertThat(jobs.findAttempts(job.id())).isEmpty();
            } finally {
                blocker.rollback();
                pool.shutdownNow();
            }
        }
    }

    @RepeatedTest(5)
    void competingOutcomesHaveOneWinner(TestReporter reporter) throws Exception {
        try (var pool = Executors.newFixedThreadPool(2)) {
            for (var pair : List.of(List.of(true, true), List.of(true, false), List.of(false, false))) {
                var job = running(2);
                var start = new CyclicBarrier(2);
                var calls = pair.stream().map(operation -> pool.submit(() -> {
                    start.await(5, TimeUnit.SECONDS);
                    return finish(job.id(), job.leaseId(), operation);
                })).toList();
                boolean first = calls.getFirst().get(8, TimeUnit.SECONDS);
                boolean second = calls.getLast().get(8, TimeUnit.SECONDS);
                assertThat(first).isNotEqualTo(second);
                boolean wonCompletion = first ? pair.getFirst() : pair.getLast();
                String outcome = wonCompletion ? "succeeded" : "failed_retry";
                checkOutcome(job, wonCompletion ? JobStatus.SUCCEEDED : JobStatus.READY, outcome,
                        wonCompletion ? null : "handler error");
                assertThat(jobs.findAttempts(job.id())).hasSize(1);
                reporter.publishEntry("race " + pair, outcome);
            }
        }
    }
}
