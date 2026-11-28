package com.forge.store;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;

import com.forge.domain.EnqueueCommand;
import com.forge.domain.Job;
import com.forge.domain.JobStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
public class JdbcJobRepository implements JobRepository {
    private static final String COLUMNS = """
            id, queue, kind, payload, status, priority, run_at, attempts, total_attempts,
            max_attempts, lease_id, locked_by, locked_until, started_at, idempotency_key,
            last_error, created_at, updated_at, finished_at
            """;
    private static final String INSERT = """
            INSERT INTO jobs (queue, kind, payload, priority, run_at, max_attempts, idempotency_key)
            VALUES (:queue, :kind, CAST(:payload AS jsonb), :priority, COALESCE(:runAt, now()),
                    :maxAttempts, :key)
            RETURNING
            """ + COLUMNS;
    private static final String FIND = "SELECT " + COLUMNS + """
            FROM jobs WHERE id = :id
            """;

    private final JdbcClient jdbc;

    public JdbcJobRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public Job insert(EnqueueCommand command) {
        var schedule = command.runAt() == null ? null : command.runAt().atOffset(ZoneOffset.UTC);
        return jdbc.sql(INSERT)
                .param("queue", command.queue())
                .param("kind", command.kind())
                .param("payload", command.payloadJson())
                .param("priority", command.priority())
                .param("runAt", schedule, Types.TIMESTAMP_WITH_TIMEZONE)
                .param("maxAttempts", command.maxAttempts())
                .param("key", command.idempotencyKey(), Types.VARCHAR)
                .query(JdbcJobRepository::mapJob).single();
    }

    @Override
    public Optional<Job> findById(UUID id) {
        return jdbc.sql(FIND).param("id", id).query(JdbcJobRepository::mapJob).optional();
    }

    private static Job mapJob(ResultSet row, int index) throws SQLException {
        return new Job(row.getObject("id", UUID.class), row.getString("queue"), row.getString("kind"),
                row.getString("payload"), JobStatus.fromDatabase(row.getString("status")), row.getInt("priority"),
                instant(row, "run_at"), row.getInt("attempts"), row.getLong("total_attempts"),
                row.getInt("max_attempts"), row.getObject("lease_id", UUID.class), row.getString("locked_by"),
                instant(row, "locked_until"), instant(row, "started_at"), row.getString("idempotency_key"),
                row.getString("last_error"), instant(row, "created_at"), instant(row, "updated_at"),
                instant(row, "finished_at"));
    }

    private static Instant instant(ResultSet row, String column) throws SQLException {
        var timestamp = row.getObject(column, OffsetDateTime.class);
        return timestamp == null ? null : timestamp.toInstant();
    }
}
