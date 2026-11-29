package com.forge.integration;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;

import com.forge.domain.EnqueueCommand;
import com.forge.domain.Job;
import com.forge.domain.JobAttempt;
import com.forge.domain.JobStatus;
import com.forge.store.JobRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class RetryRepositoryIT extends AbstractPostgresIT {
    private static final Duration LEASE = Duration.ofMinutes(2);
    private static final Duration DELAY = Duration.ofNanos(600_123_000);
    @Autowired JobRepository jobs;
    @Autowired JdbcClient jdbc;

    private Job running(int max) {
        var inserted = jobs.insert(new EnqueueCommand("retry-" + UUID.randomUUID(), "flaky", "{\"failures\":2}",
                12, null, max, "original-key"));
        return jobs.claimNext(inserted.queue(), "worker-a", LEASE).orElseThrow();
    }

    private void checkFailure(Job original, Job result, boolean terminal) {
        assertThat(result.status()).isEqualTo(terminal ? JobStatus.DEAD : JobStatus.READY);
        assertThat(result.runAt()).isEqualTo(terminal ? original.runAt() : result.updatedAt().plus(DELAY));
        assertThat(result.finishedAt()).isEqualTo(terminal ? result.updatedAt() : null);
        assertThat(result.lastError()).isEqualTo("error");
        assertThat(result.leaseId()).isNull();
        assertThat(result.lockedBy()).isNull();
        assertThat(result.lockedUntil()).isNull();
        assertThat(result).usingRecursiveComparison().ignoringFields("status", "runAt", "finishedAt", "updatedAt",
                "lastError", "leaseId", "lockedBy", "lockedUntil").isEqualTo(original);
        assertThat(jobs.findAttempts(original.id())).singleElement().satisfies(a -> assertThat(a).isEqualTo(
                new JobAttempt(a.id(), original.id(), original.totalAttempts(), original.lockedBy(), original.startedAt(),
                        result.updatedAt(), terminal ? "failed_dead" : "failed_retry", "error")));
    }

    @Test
    void positiveDelayStartsAtDatabaseDecisionAndGatesTheNextClaim() {
        var job = running(3);
        var before = jdbc.sql("SELECT clock_timestamp()").query(OffsetDateTime.class).single().toInstant();
        assertThat(jobs.fail(job.id(), job.leaseId(), "error", DELAY, false)).isTrue();
        var ready = jobs.findById(job.id()).orElseThrow();
        assertThat(ready.updatedAt()).isBetween(before, jdbc.sql("SELECT clock_timestamp()").query(OffsetDateTime.class).single().toInstant());
        checkFailure(job, ready, false);
        assertThat(jobs.claimNext(job.queue(), "worker-b", LEASE)).isEmpty();
        var next = await().atMost(Duration.ofSeconds(5)).until(() -> jobs.claimNext(job.queue(), "worker-b", LEASE),
                Optional::isPresent).orElseThrow();
        assertThat(next.startedAt()).isAfterOrEqualTo(ready.runAt());
        assertThat(next.leaseId()).isNotEqualTo(job.leaseId());
        assertThat(next.attempts()).isEqualTo(2);
        assertThat(next.totalAttempts()).isEqualTo(2);
        LoggerFactory.getLogger(getClass()).info("Retry decision={} scheduled={} reclaimed={}", ready.updatedAt(), ready.runAt(), next.startedAt());
    }

    @ParameterizedTest
    @CsvSource({"1,false", "5,true"})
    void terminalFailurePreservesScheduleAndReplayPreservesLifetime(int max, boolean permanent) {
        var job = running(max);
        assertThat(jobs.fail(job.id(), job.leaseId(), "error", DELAY, permanent)).isTrue();
        var dead = jobs.findById(job.id()).orElseThrow();
        checkFailure(job, dead, true);
        var history = jobs.findAttempts(job.id());
        var ready = jobs.replayDead(job.id()).orElseThrow();
        assertThat(ready.status()).isEqualTo(JobStatus.READY);
        assertThat(ready.attempts()).isZero();
        assertThat(ready.runAt()).isEqualTo(ready.updatedAt()).isAfterOrEqualTo(dead.updatedAt());
        assertThat(ready.lastError()).isNull();
        assertThat(ready.finishedAt()).isNull();
        assertThat(ready.startedAt()).isNull();
        assertThat(ready).usingRecursiveComparison().ignoringFields("status", "attempts", "runAt", "updatedAt", "lastError",
                "finishedAt", "startedAt").isEqualTo(dead);
        assertThat(jobs.replayDead(job.id())).isEmpty();
        assertThat(jobs.findAttempts(job.id())).isEqualTo(history);
        assertThat(jobs.claimNext(job.queue(), "worker-b", LEASE)).hasValueSatisfying(next -> {
            assertThat(next.attempts()).isOne();
            assertThat(next.totalAttempts()).isEqualTo(2);
        });
    }

    @ParameterizedTest
    @CsvSource({"5,false", "1,false", "5,true"})
    void conflictRollsBackDelayedExhaustedAndPermanentFailures(int max, boolean permanent) {
        var job = running(max);
        jdbc.sql("INSERT INTO job_attempts(job_id,attempt_no,outcome) VALUES (:id,1,'succeeded')").param("id", job.id()).update();
        var fixture = jobs.findAttempts(job.id());
        assertThatThrownBy(() -> jobs.fail(job.id(), job.leaseId(), "error", DELAY, permanent))
                .isInstanceOf(DuplicateKeyException.class);
        assertThat(jobs.findById(job.id())).contains(job);
        assertThat(jobs.findAttempts(job.id())).isEqualTo(fixture);
    }

    @Test
    void bothFailureClassificationsRejectMissingNonrunningWrongOldAndExpiredOwners() {
        reject(UUID.randomUUID(), UUID.randomUUID());
        var first = running(4);
        reject(first.id(), UUID.randomUUID());
        assertThat(jobs.fail(first.id(), first.leaseId(), "immediate", Duration.ZERO, false)).isTrue();
        var ready = jobs.findById(first.id()).orElseThrow();
        assertThat(ready.runAt()).isEqualTo(ready.updatedAt());
        reject(first.id(), first.leaseId());
        var second = jobs.claimNext(first.queue(), "worker-b", LEASE).orElseThrow();
        reject(second.id(), first.leaseId());
        jdbc.sql("UPDATE jobs SET locked_until=clock_timestamp() WHERE id=:id").param("id", second.id()).update();
        reject(second.id(), second.leaseId());
    }

    private void reject(UUID id, UUID token) {
        var before = jobs.findById(id);
        var history = jobs.findAttempts(id);
        for (boolean permanent : new boolean[]{false, true}) {
            assertThat(jobs.fail(id, token, "late", DELAY, permanent)).isFalse();
            assertThat(jobs.findById(id)).isEqualTo(before);
            assertThat(jobs.findAttempts(id)).isEqualTo(history);
        }
    }
}
