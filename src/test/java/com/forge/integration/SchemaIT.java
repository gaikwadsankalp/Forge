package com.forge.integration;

import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.MigrationInfo;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;

import static org.assertj.core.api.Assertions.assertThat;

class SchemaIT extends AbstractPostgresIT {
    @Autowired JdbcClient jdbc;
    @Autowired Flyway flyway;

    @Test
    void validatesBothMigrationsAndTheirTables() {
        flyway.validate();
        assertThat(flyway.info().applied()).extracting(MigrationInfo::getScript)
                .containsExactly("V1__jobs.sql", "V2__job_attempts.sql");
        assertThat(flyway.migrate().migrationsExecuted).isZero();
        assertThat(jdbc.sql("SELECT tablename FROM pg_tables WHERE schemaname=current_schema()")
                .query(String.class).list()).containsExactlyInAnyOrder("jobs", "job_attempts", "flyway_schema_history");
    }

    @Test
    void jobsColumnsMatchContract() {
        assertColumns("jobs", """
                id uuid NO gen_random_uuid()
                queue text NO 'default'::text
                kind text NO
                payload jsonb NO '{}'::jsonb
                status text NO 'ready'::text
                priority int4 NO 0
                run_at timestamptz NO now()
                attempts int4 NO 0
                total_attempts int8 NO 0
                max_attempts int4 NO 5
                lease_id uuid YES
                locked_by text YES
                locked_until timestamptz YES
                started_at timestamptz YES
                idempotency_key text YES
                last_error text YES
                created_at timestamptz NO now()
                updated_at timestamptz NO now()
                finished_at timestamptz YES
                """);
    }

    @Test
    void historyColumnsMatchContract() {
        assertColumns("job_attempts", """
                id int8 NO nextval('job_attempts_id_seq'::regclass)
                job_id uuid NO
                attempt_no int8 NO
                worker_id text YES
                started_at timestamptz YES
                finished_at timestamptz NO now()
                outcome text NO
                error text YES
                """);
    }

    private void assertColumns(String table, String expected) {
        var actual = jdbc.sql("""
                SELECT concat_ws(' ', column_name, udt_name, is_nullable, column_default)
                FROM information_schema.columns
                WHERE table_schema=current_schema() AND table_name=:table
                ORDER BY ordinal_position
                """).param("table", table).query(String.class).list();
        assertThat(actual).containsExactlyElementsOf(expected.lines().toList());
    }

    @Test
    void hasExpectedIndexesIncludingPredicatesAndOrdering() {
        assertThat(jdbc.sql("""
                SELECT indexdef FROM pg_indexes
                WHERE schemaname=current_schema() AND tablename IN ('jobs','job_attempts')
                """).query(String.class).list()).containsExactlyInAnyOrder(
                "CREATE UNIQUE INDEX jobs_pkey ON public.jobs USING btree (id)",
                "CREATE UNIQUE INDEX jobs_idem ON public.jobs USING btree (queue, idempotency_key) WHERE (idempotency_key IS NOT NULL)",
                "CREATE INDEX jobs_ready ON public.jobs USING btree (queue, priority DESC, run_at, id) WHERE (status = 'ready'::text)",
                "CREATE INDEX jobs_running_expiry ON public.jobs USING btree (locked_until) WHERE (status = 'running'::text)",
                "CREATE UNIQUE INDEX job_attempts_pkey ON public.job_attempts USING btree (id)",
                "CREATE UNIQUE INDEX job_attempts_job_id_attempt_no_key ON public.job_attempts USING btree (job_id, attempt_no)");
    }
}
