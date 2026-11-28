package com.forge.integration;

import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.UUID;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import com.forge.domain.JobStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.simple.JdbcClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JobConstraintsIT extends AbstractPostgresIT {
    @Autowired JdbcClient jdbc;

    // Fixture statements autocommit independently so a rejected write cannot abort later checks.
    private static void rejects(String sqlState, Runnable write) {
        assertThatThrownBy(write::run).isInstanceOf(DataIntegrityViolationException.class)
                .rootCause().isInstanceOfSatisfying(SQLException.class,
                        error -> assertThat(error.getSQLState()).isEqualTo(sqlState));
    }

    private UUID newJob() {
        return jdbc.sql("INSERT INTO jobs (kind) VALUES ('fixture') RETURNING id").query(UUID.class).single();
    }

    static Stream<Arguments> leaseCases() {
        return Arrays.stream(JobStatus.values()).flatMap(status -> IntStream.range(0, 8)
                .mapToObj(mask -> Arguments.of(status, (mask & 1) != 0, (mask & 2) != 0, (mask & 4) != 0)));
    }

    @ParameterizedTest(name = "{0} leaseId={1}, deadline={2}, worker={3}")
    @MethodSource("leaseCases")
    void enforcesLeaseShape(JobStatus status, boolean hasId, boolean hasDeadline, boolean hasWorker) {
        var write = jdbc.sql("""
                INSERT INTO jobs (kind, status, lease_id, locked_until, locked_by)
                VALUES ('fixture', :status, :lease, :deadline, :worker)
                """).param("status", status.databaseValue())
                .param("lease", hasId ? UUID.randomUUID() : null)
                .param("deadline", hasDeadline ? OffsetDateTime.parse("2000-01-01T00:00:00Z") : null)
                .param("worker", hasWorker ? "worker" : null);
        boolean valid = status == JobStatus.RUNNING
                ? hasId && hasDeadline && hasWorker : !hasId && !hasDeadline && !hasWorker;
        if (valid) {
            assertThat(write.update()).isOne();
        } else {
            rejects("23514", write::update);
        }
    }

    @Test
    void rejectsInvalidTransitionAndUnknownStatus() {
        var id = newJob();
        rejects("23514", () -> jdbc.sql("UPDATE jobs SET status='running' WHERE id=:id").param("id", id).update());
        rejects("23514", () -> jdbc.sql("UPDATE jobs SET status='waiting' WHERE id=:id").param("id", id).update());
    }

    @ParameterizedTest
    @CsvSource({"-1,0,1", "2,1,3", "0,0,0"})
    void enforcesAttemptBudgets(int attempts, long total, int max) {
        rejects("23514", () -> jdbc.sql("""
                INSERT INTO jobs (kind, attempts, total_attempts, max_attempts)
                VALUES ('fixture', :attempts, :total, :max)
                """).param("attempts", attempts).param("total", total).param("max", max).update());
    }

    private int history(UUID job, long number, String outcome) {
        return jdbc.sql("""
                INSERT INTO job_attempts (job_id, attempt_no, outcome) VALUES (:job, :number, :outcome)
                """).param("job", job).param("number", number).param("outcome", outcome).update();
    }

    @ParameterizedTest
    @ValueSource(strings = {"succeeded", "failed_retry", "failed_dead", "lease_expired"})
    void acceptsApprovedOutcome(String outcome) {
        assertThat(history(newJob(), 1, outcome)).isOne();
    }

    @ParameterizedTest
    @ValueSource(strings = {"lease_lost", "unknown"})
    void rejectsInvalidOutcome(String outcome) {
        var job = newJob();
        rejects("23514", () -> history(job, 1, outcome));
    }

    @Test
    void enforcesLifetimeNumberAndForeignKey() {
        var first = newJob();
        var second = newJob();
        long number = 3_000_000_000L;
        rejects("23514", () -> history(first, 0, "succeeded"));
        rejects("23503", () -> history(UUID.randomUUID(), 1, "succeeded"));
        assertThat(history(first, number, "succeeded")).isOne();
        rejects("23505", () -> history(first, number, "failed_retry"));
        assertThat(history(second, number, "failed_dead")).isOne();
        jdbc.sql("DELETE FROM jobs WHERE id=:job").param("job", first).update();
        var lookup = "SELECT attempt_no FROM job_attempts WHERE job_id=:job";
        assertThat(jdbc.sql(lookup).param("job", first).query(Long.class).list()).isEmpty();
        assertThat(jdbc.sql(lookup).param("job", second).query(Long.class).list()).containsExactly(number);
    }
}
