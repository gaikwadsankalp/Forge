package com.forge.integration;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import com.forge.domain.EnqueueCommand;
import com.forge.domain.Job;
import com.forge.domain.JobAttempt;
import com.forge.domain.JobStatus;
import com.forge.store.JobRepository;
import org.junit.jupiter.api.AfterEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;

@TestPropertySource(properties = {"spring.flyway.schemas=t7_manual", "spring.datasource.hikari.schema=t7_manual"})
abstract class SweepTestSupport extends AbstractPostgresIT {
    static final Duration LIVE = Duration.ofMinutes(2);
    @Autowired JobRepository jobs;
    @Autowired JdbcClient jdbc;
    @Autowired TransactionTemplate tx;
    private final List<UUID> ids = new ArrayList<>();

    Job insert(int max) {
        var job = jobs.insert(new EnqueueCommand("t7-" + UUID.randomUUID(), "echo", "{\"value\":7}",
                12, null, max, "key"));
        ids.add(job.id());
        return job;
    }

    Job running(int max, Duration duration) {
        var job = insert(max);
        return jobs.claimNext(job.queue(), "worker-a", duration).orElseThrow();
    }

    Job expired(int max, int secondsAgo) {
        var job = running(max, LIVE);
        jdbc.sql("UPDATE jobs SET locked_until=clock_timestamp()-make_interval(secs => :age) WHERE id=:id")
                .param("age", secondsAgo).param("id", job.id()).update();
        return read(job);
    }

    Job read(Job job) {
        return jobs.findById(job.id()).orElseThrow();
    }

    void assertRecovery(Job before) {
        var row = read(before);
        boolean retry = before.attempts() < before.maxAttempts();
        assertThat(row.status()).isEqualTo(retry ? JobStatus.READY : JobStatus.DEAD);
        assertThat(row.lockedBy()).isNull();
        assertThat(row.leaseId()).isNull();
        assertThat(row.lockedUntil()).isNull();
        assertThat(row.lastError()).isEqualTo("lease expired");
        assertThat(row.runAt()).isEqualTo(retry ? row.updatedAt() : before.runAt());
        assertThat(row.finishedAt()).isEqualTo(retry ? null : row.updatedAt());
        assertThat(row.updatedAt()).isAfterOrEqualTo(before.lockedUntil());
        assertThat(row).usingRecursiveComparison().ignoringFields("status", "lockedBy", "leaseId", "lockedUntil",
                "lastError", "runAt", "updatedAt", "finishedAt").isEqualTo(before);
        assertThat(jobs.findAttempts(row.id())).singleElement().satisfies(a -> assertThat(a).isEqualTo(
                new JobAttempt(a.id(), row.id(), before.totalAttempts(), before.lockedBy(), before.startedAt(),
                        row.updatedAt(), "lease_expired", "lease expired")));
    }

    void assertOldTokenRejected(Job old) {
        var before = read(old);
        var history = jobs.findAttempts(old.id());
        assertThat(jobs.heartbeat(old.id(), old.leaseId(), LIVE)).isFalse();
        assertThat(jobs.complete(old.id(), old.leaseId())).isFalse();
        assertThat(jobs.fail(old.id(), old.leaseId(), "late", Duration.ZERO, false)).isFalse();
        assertThat(read(old)).isEqualTo(before);
        assertThat(jobs.findAttempts(old.id())).isEqualTo(history);
    }

    Instant dbTime() {
        return jdbc.sql("SELECT clock_timestamp()").query(OffsetDateTime.class).single().toInstant();
    }

    @AfterEach
    void removeOwnFixtures() {
        if (!ids.isEmpty()) {
            jdbc.sql("DELETE FROM jobs WHERE id IN (:ids)").param("ids", ids).update();
        }
    }
}
