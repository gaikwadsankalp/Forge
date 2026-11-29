package com.forge.integration;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.forge.domain.EnqueueCommand;
import com.forge.domain.Job;
import com.forge.domain.JobStatus;
import com.forge.store.JobRepository;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestReporter;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class HeartbeatRepositoryIT extends AbstractPostgresIT {
    private static final Duration LEASE = Duration.ofMillis(30_125);
    @Autowired JobRepository jobs;
    @Autowired JdbcClient jdbc;
    @Autowired TransactionTemplate tx;

    private Job insert(int max) {
        return jobs.insert(new EnqueueCommand("hb-" + UUID.randomUUID(), "echo", "{}", 5, null, max, null));
    }

    private Job claim(Job ready) {
        return jobs.claimNext(ready.queue(), "worker", LEASE).orElseThrow();
    }

    private void rejected(UUID id, UUID lease) {
        var before = jobs.findById(id);
        var history = jobs.findAttempts(id);
        assertThat(jobs.heartbeat(id, lease, LEASE)).isFalse();
        assertThat(jobs.findById(id)).isEqualTo(before);
        assertThat(jobs.findAttempts(id)).isEqualTo(history);
    }

    @Test
    void renewsOnlyDeadlineAndUpdatedAtFromDatabaseClock() {
        var job = claim(insert(2));
        var duration = Duration.ofNanos(45_123_456_000L);
        var before = jdbc.sql("SELECT clock_timestamp()").query(OffsetDateTime.class).single().toInstant();
        assertThat(jobs.heartbeat(job.id(), job.leaseId(), duration)).isTrue();
        var after = jdbc.sql("SELECT clock_timestamp()").query(OffsetDateTime.class).single().toInstant();
        var renewed = jobs.findById(job.id()).orElseThrow();
        assertThat(renewed.updatedAt()).isBetween(before, after);
        assertThat(renewed.lockedUntil()).isEqualTo(renewed.updatedAt().plus(duration)).isAfter(job.lockedUntil());
        assertThat(renewed).usingRecursiveComparison().ignoringFields("updatedAt", "lockedUntil").isEqualTo(job);
        assertThat(jobs.findAttempts(job.id())).isEmpty();
    }

    @Test
    void databaseExceptionPropagatesAndLaterRenewalCanSucceed() {
        var job = claim(insert(1));
        assertThatThrownBy(() -> tx.executeWithoutResult(status -> {
            jdbc.sql("SET TRANSACTION READ ONLY").update();
            jobs.heartbeat(job.id(), job.leaseId(), LEASE);
        })).isInstanceOf(org.springframework.dao.DataAccessException.class);
        assertThat(jobs.findById(job.id())).contains(job);
        assertThat(jobs.heartbeat(job.id(), job.leaseId(), LEASE)).isTrue();
    }

    @Test
    void rejectsMissingExpiredWrongAndSupersededOwnersWithoutChangingRowsOrHistory() {
        var ready = insert(2);
        rejected(UUID.randomUUID(), UUID.randomUUID());
        rejected(ready.id(), UUID.randomUUID());
        var first = claim(ready);
        rejected(first.id(), UUID.randomUUID());
        assertThat(jobs.fail(first.id(), first.leaseId(), "retry", Duration.ZERO, false)).isTrue();
        rejected(first.id(), first.leaseId());
        var second = claim(ready);
        rejected(second.id(), first.leaseId());
        assertThat(jobs.complete(second.id(), second.leaseId())).isTrue();
        rejected(second.id(), second.leaseId());

        var dead = claim(insert(1));
        assertThat(jobs.fail(dead.id(), dead.leaseId(), "terminal", Duration.ZERO, false)).isTrue();
        rejected(dead.id(), dead.leaseId());
        var expired = claim(insert(1));
        jdbc.sql("UPDATE jobs SET locked_until=clock_timestamp() WHERE id=:id").param("id", expired.id()).update();
        rejected(expired.id(), expired.leaseId());
    }

    private boolean outcome(Job job, String outcome) {
        return outcome.equals("succeeded") ? jobs.complete(job.id(), job.leaseId())
                : jobs.fail(job.id(), job.leaseId(), "failed", Duration.ZERO, false);
    }

    @RepeatedTest(5)
    void heartbeatRacesEachOutcomeInBothLockOrders(TestReporter reporter) throws Exception {
        try (var pool = Executors.newSingleThreadExecutor()) {
            for (var expected : new String[]{"succeeded", "failed_retry", "failed_dead"}) {
                for (boolean heartbeatFirst : new boolean[]{true, false}) {
                    var job = claim(insert(expected.equals("failed_dead") ? 1 : 2));
                    var waitingPid = new CompletableFuture<Integer>();
                    // Hold the first write open until PostgreSQL confirms the competing writer is waiting.
                    var other = tx.execute(status -> {
                        boolean first = heartbeatFirst ? jobs.heartbeat(job.id(), job.leaseId(), LEASE) : outcome(job, expected);
                        assertThat(first).isTrue();
                        int blocker = jdbc.sql("SELECT pg_backend_pid()").query(Integer.class).single();
                        var future = pool.submit(() -> tx.execute(second -> {
                            jdbc.sql("SET LOCAL lock_timeout='8s'").update();
                            waitingPid.complete(jdbc.sql("SELECT pg_backend_pid()").query(Integer.class).single());
                            return heartbeatFirst ? outcome(job, expected) : jobs.heartbeat(job.id(), job.leaseId(), LEASE);
                        }));
                        await().atMost(Duration.ofSeconds(4)).until(() -> waitingPid.isDone() && jdbc.sql(
                                "SELECT :blocker=ANY(pg_blocking_pids(:waiter))").param("blocker", blocker)
                                .param("waiter", waitingPid.join()).query(Boolean.class).single());
                        return future;
                    });
                    assertThat(other.get(5, TimeUnit.SECONDS)).isEqualTo(heartbeatFirst);
                    var result = jobs.findById(job.id()).orElseThrow();
                    var state = switch (expected) {
                        case "succeeded" -> JobStatus.SUCCEEDED;
                        case "failed_retry" -> JobStatus.READY;
                        default -> JobStatus.DEAD;
                    };
                    assertThat(result.status()).isEqualTo(state);
                    assertThat(result.leaseId()).isNull();
                    assertThat(result.lockedBy()).isNull();
                    assertThat(result.lockedUntil()).isNull();
                    assertThat(result.attempts()).isOne();
                    assertThat(result.totalAttempts()).isOne();
                    assertThat(jobs.findAttempts(job.id())).singleElement().satisfies(row -> {
                        assertThat(row.outcome()).isEqualTo(expected);
                        assertThat(row.attemptNo()).isOne();
                        assertThat(row.workerId()).isEqualTo(job.lockedBy());
                        assertThat(row.startedAt()).isEqualTo(job.startedAt());
                        assertThat(row.finishedAt()).isEqualTo(result.updatedAt());
                    });
                    if (state == JobStatus.READY) {
                        claim(result);
                    }
                    rejected(job.id(), job.leaseId());
                    reporter.publishEntry(expected + (heartbeatFirst ? " heartbeat first" : " outcome first"), "passed");
                }
            }
        }
    }
}
