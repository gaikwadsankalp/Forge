package com.forge.concurrency;

import java.util.Set;
import java.util.UUID;

import com.forge.worker.JobContext;
import org.springframework.jdbc.core.simple.JdbcClient;

final class ExecutionLedger {
    private final JdbcClient jdbc;

    ExecutionLedger(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    void create() {
        jdbc.sql("""
                CREATE TABLE execution_ledger (
                    invocation_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                    job_id uuid NOT NULL, worker_id text NOT NULL, lease_id uuid NOT NULL,
                    entered_at timestamptz NOT NULL DEFAULT clock_timestamp(), exited_at timestamptz
                )
                """).update();
    }

    long enter(JobContext ctx) {
        return jdbc.sql("""
                INSERT INTO execution_ledger(job_id, worker_id, lease_id) VALUES (:job, :worker, :lease)
                RETURNING invocation_id
                """).param("job", ctx.jobId()).param("worker", Thread.currentThread().getName())
                .param("lease", ctx.leaseId()).query(Long.class).single();
    }

    void exit(long invocation) {
        int changed = jdbc.sql("UPDATE execution_ledger SET exited_at=clock_timestamp() WHERE invocation_id=:id")
                .param("id", invocation).update();
        if (changed != 1) {
            throw new IllegalStateException("Missing execution ledger entry " + invocation);
        }
    }

    Set<UUID> duplicates() {
        return jdbc.sql("SELECT job_id FROM execution_ledger GROUP BY job_id HAVING count(*) > 1")
                .query(UUID.class).set();
    }

    Set<UUID> overlaps() {
        return jdbc.sql("""
                SELECT DISTINCT job_id FROM (
                    SELECT job_id, entered_at, max(coalesce(exited_at, 'infinity')) OVER (
                        PARTITION BY job_id ORDER BY entered_at, invocation_id
                        ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                    ) AS latest_previous_exit FROM execution_ledger
                ) intervals WHERE entered_at < latest_previous_exit
                """).query(UUID.class).set();
    }
}
