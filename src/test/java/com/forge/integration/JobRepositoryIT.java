package com.forge.integration;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.UUID;

import com.forge.domain.EnqueueCommand;
import com.forge.domain.Job;
import com.forge.domain.JobStatus;
import com.forge.store.JobRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.ObjectMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JobRepositoryIT extends AbstractPostgresIT {
    private static final String PAYLOAD = """
            { "z": [3, {"ok":true}], "a": "quote's fine" }
            """;
    @Autowired JobRepository jobs;
    @Autowired JdbcClient jdbc;
    @Autowired ObjectMapper json;

    private Job insert(String queue, Instant runAt, String key) {
        return jobs.insert(new EnqueueCommand(queue, "echo", PAYLOAD, 7, runAt, 3, key));
    }

    private Instant databaseTime() {
        return jdbc.sql("SELECT clock_timestamp()").query(OffsetDateTime.class).single().toInstant();
    }

    @Test
    void returnsAndReadsDatabaseGeneratedRow() {
        var before = databaseTime();
        var job = insert("bulk", null, null);
        assertThat(job.id()).isNotNull();
        assertThat(job.status()).isEqualTo(JobStatus.READY);
        assertThat(job.queue()).isEqualTo("bulk");
        assertThat(job.kind()).isEqualTo("echo");
        assertThat(json.readTree(job.payloadJson())).isEqualTo(json.readTree(PAYLOAD));
        assertThat(job.priority()).isEqualTo(7);
        assertThat(job.maxAttempts()).isEqualTo(3);
        assertThat(job.attempts()).isZero();
        assertThat(job.totalAttempts()).isZero();
        assertThat(job.createdAt()).isBetween(before, databaseTime());
        assertThat(job.runAt()).isEqualTo(job.createdAt());
        assertThat(job.updatedAt()).isEqualTo(job.createdAt());
        assertThat(job.leaseId()).isNull();
        assertThat(job.lockedBy()).isNull();
        assertThat(job.lockedUntil()).isNull();
        assertThat(job.startedAt()).isNull();
        assertThat(job.idempotencyKey()).isNull();
        assertThat(job.lastError()).isNull();
        assertThat(job.finishedAt()).isNull();
        assertThat(jobs.findById(job.id())).contains(job);
        assertThat(jobs.findById(UUID.randomUUID())).isEmpty();
    }

    @Test
    void preservesExplicitScheduleAndNonNullMetadata() {
        var schedule = databaseTime().plusSeconds(3600);
        var job = insert("scheduled", schedule, UUID.randomUUID().toString());
        assertThat(job.runAt()).isEqualTo(schedule);
        var lease = UUID.randomUUID();
        jdbc.sql("""
                UPDATE jobs SET status='running', lease_id=:lease, locked_by='worker', locked_until=run_at,
                    started_at=created_at, last_error='previous failure', attempts=1, total_attempts=3000000000
                WHERE id=:id
                """).param("lease", lease).param("id", job.id()).update();
        var running = jobs.findById(job.id()).orElseThrow();
        assertThat(running.status()).isEqualTo(JobStatus.RUNNING);
        assertThat(running.leaseId()).isEqualTo(lease);
        assertThat(running.lockedBy()).isEqualTo("worker");
        assertThat(running.lockedUntil()).isEqualTo(schedule);
        assertThat(running.startedAt()).isEqualTo(job.createdAt());
        assertThat(running.lastError()).isEqualTo("previous failure");
        assertThat(running.attempts()).isOne();
        assertThat(running.totalAttempts()).isEqualTo(3_000_000_000L);
    }

    @ParameterizedTest
    @EnumSource(value = JobStatus.class, names = {"SUCCEEDED", "DEAD"})
    void readsTerminalStatusAndFinishTime(JobStatus status) {
        var job = insert("terminal", null, null);
        jdbc.sql("UPDATE jobs SET status=:status, finished_at=created_at WHERE id=:id")
                .param("status", status.databaseValue()).param("id", job.id()).update();
        var terminal = jobs.findById(job.id()).orElseThrow();
        assertThat(terminal.status()).isEqualTo(status);
        assertThat(terminal.finishedAt()).isEqualTo(job.createdAt());
    }

    @Test
    void appliesUniquenessOnlyToNonNullKeysInTheSameQueue() {
        var key = UUID.randomUUID().toString();
        assertThat(insert("a", null, null).id()).isNotEqualTo(insert("a", null, null).id());
        assertThat(insert("a", null, key).idempotencyKey()).isEqualTo(key);
        assertThatThrownBy(() -> insert("a", null, key)).isInstanceOf(DuplicateKeyException.class);
        assertThat(insert("b", null, key).idempotencyKey()).isEqualTo(key);
    }
}
