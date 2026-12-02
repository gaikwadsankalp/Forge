package com.forge.store;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import com.forge.domain.EnqueueCommand;
import com.forge.domain.Job;
import com.forge.domain.JobAttempt;
import com.forge.domain.JobStatus;
import com.forge.domain.QueueStats;
import com.forge.metrics.JobMetrics;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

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
            """;
    private static final String RETURNING = " RETURNING " + COLUMNS;
    private static final String INSERT_IF_ABSENT = INSERT + """
            ON CONFLICT (queue, idempotency_key) WHERE idempotency_key IS NOT NULL
            DO NOTHING
            """ + RETURNING;
    private static final String FIND = "SELECT " + COLUMNS + """
            FROM jobs WHERE id = :id
            """;

    private static final String CLAIM = """
            WITH next AS (
                SELECT id FROM jobs
                WHERE queue = :queue AND status = 'ready' AND run_at <= now()
                ORDER BY priority DESC, run_at, id
                LIMIT 1 FOR UPDATE SKIP LOCKED
            )
            UPDATE jobs AS j
            SET status = 'running', attempts = j.attempts + 1, total_attempts = j.total_attempts + 1,
                lease_id = gen_random_uuid(), locked_by = :worker, started_at = now(),
                locked_until = now() + CAST(:duration AS interval), updated_at = now()
            FROM next WHERE j.id = next.id AND j.status = 'ready'
            RETURNING j.*
            """;

    // Sample the database clock after acquiring the row lock, even after a lock wait.
    private static final String LOCK_OWNER = """
            WITH owned AS MATERIALIZED (
                SELECT id, lease_id, locked_until, locked_by, started_at FROM jobs
                WHERE id = :id AND status = 'running' AND lease_id = :lease
                FOR UPDATE
            ), decision AS MATERIALIZED (
                SELECT owned.*, clock_timestamp() AS t FROM owned
            )
            """;
    private static final String LIVE_OWNER = """
            FROM decision AS d WHERE j.id = d.id AND j.status = 'running'
              AND j.lease_id = d.lease_id AND d.locked_until > d.t
            """;
    private static final String HEARTBEAT = LOCK_OWNER + """
            UPDATE jobs AS j SET locked_until = d.t + make_interval(secs => :leaseSeconds), updated_at = d.t
            """ + LIVE_OWNER + " RETURNING j.id";
    private static final String OUTCOME = LOCK_OWNER + ", transitioned AS (";
    private static final String RECORD_LIVE_OUTCOME = LIVE_OWNER + """
            RETURNING j.id, j.total_attempts, d.locked_by, d.started_at, d.t,
                CASE j.status WHEN 'succeeded' THEN 'succeeded' WHEN 'ready' THEN 'failed_retry'
                              WHEN 'dead' THEN 'failed_dead' END AS outcome,
                j.last_error
            )
            INSERT INTO job_attempts (job_id, attempt_no, worker_id, started_at, finished_at, outcome, error)
            SELECT id, total_attempts, locked_by, started_at, t, outcome, last_error FROM transitioned
            """;
    private static final String COMPLETE = OUTCOME + """
            UPDATE jobs AS j SET status = 'succeeded', finished_at = d.t, updated_at = d.t,
                last_error = NULL, lease_id = NULL, locked_by = NULL, locked_until = NULL
            """ + RECORD_LIVE_OUTCOME;
    private static final String FAIL = OUTCOME + """
            UPDATE jobs AS j SET status = CASE WHEN :permanent OR attempts >= max_attempts THEN 'dead' ELSE 'ready' END,
                run_at = CASE WHEN NOT :permanent AND attempts < max_attempts
                              THEN d.t + CAST(:delay AS interval) ELSE run_at END,
                finished_at = CASE WHEN :permanent OR attempts >= max_attempts THEN d.t END, updated_at = d.t,
                last_error = :error, lease_id = NULL, locked_by = NULL, locked_until = NULL
            """ + RECORD_LIVE_OUTCOME;
    private static final String REPLAY = """
            UPDATE jobs SET status = 'ready', attempts = 0, run_at = now(), started_at = NULL,
                finished_at = NULL, last_error = NULL, updated_at = now()
            WHERE id = :id AND status = 'dead'
            """ + RETURNING;

    private static final String SELECT_EXPIRED = """
            SELECT id, lease_id, locked_by FROM jobs
            WHERE status = 'running' AND locked_until <= now()
            ORDER BY locked_until LIMIT :batch FOR UPDATE SKIP LOCKED
            """;
    private static final String RECOVER = """
            WITH recovered AS (
                UPDATE jobs
                SET status = CASE WHEN attempts < max_attempts THEN 'ready' ELSE 'dead' END,
                    run_at = CASE WHEN attempts < max_attempts THEN statement_timestamp() ELSE run_at END,
                    finished_at = CASE WHEN attempts >= max_attempts THEN statement_timestamp() END,
                    updated_at = statement_timestamp(), last_error = 'lease expired',
                    lease_id = NULL, locked_by = NULL, locked_until = NULL
                WHERE id = :id AND status = 'running' AND lease_id = :observedLease
                  AND locked_until <= statement_timestamp()
                RETURNING id, total_attempts, started_at, updated_at
            )
            INSERT INTO job_attempts (job_id, attempt_no, worker_id, started_at, finished_at, outcome, error)
            SELECT id, total_attempts, :worker, started_at, updated_at, 'lease_expired', 'lease expired'
            FROM recovered
            """;

    private record ExpiredLease(UUID id, UUID token, String worker) {}

    private final JdbcClient jdbc;
    private final JobMetrics metrics;
    private final TransactionTemplate transactions;
    private final TransactionTemplate sweepTransaction;

    public JdbcJobRepository(JdbcClient jdbc, TransactionTemplate transactions, JobMetrics metrics) {
        this.jdbc = jdbc;
        this.metrics = metrics;
        this.transactions = transactions;
        this.sweepTransaction = new TransactionTemplate(transactions.getTransactionManager(), transactions);
        this.sweepTransaction.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
    }

    @Override
    public QueueStats stats(String queue) {
        return jdbc.sql("""
                SELECT count(*) FILTER (WHERE status = 'ready') AS ready,
                       count(*) FILTER (WHERE status = 'running') AS running,
                       count(*) FILTER (WHERE status = 'succeeded') AS succeeded,
                       count(*) FILTER (WHERE status = 'dead') AS dead,
                       floor(extract(epoch FROM now() - min(run_at)
                           FILTER (WHERE status = 'ready' AND run_at <= now())))::bigint AS age
                FROM jobs WHERE queue = :queue
                """).param("queue", queue).query((row, index) -> new QueueStats(row.getLong("ready"),
                row.getLong("running"), row.getLong("succeeded"), row.getLong("dead"),
                row.getObject("age", Long.class))).single();
    }

    @Override
    public Job insert(EnqueueCommand command) {
        return bindInsert(INSERT + RETURNING, command).query(JdbcJobRepository::mapJob).single();
    }

    @Override
    public Optional<Job> insertIfAbsent(EnqueueCommand command) {
        return bindInsert(INSERT_IF_ABSENT, command).query(JdbcJobRepository::mapJob).optional();
    }

    private JdbcClient.StatementSpec bindInsert(String sql, EnqueueCommand command) {
        var schedule = command.runAt() == null ? null : command.runAt().atOffset(ZoneOffset.UTC);
        return jdbc.sql(sql)
                .param("queue", command.queue())
                .param("kind", command.kind())
                .param("payload", command.payloadJson())
                .param("priority", command.priority())
                .param("runAt", schedule, Types.TIMESTAMP_WITH_TIMEZONE)
                .param("maxAttempts", command.maxAttempts())
                .param("key", command.idempotencyKey(), Types.VARCHAR);
    }

    @Override
    public List<Job> list(String queue, String status, Instant afterTime, UUID afterId, int limit) {
        var sql = new StringBuilder("SELECT ").append(COLUMNS).append(" FROM jobs WHERE true");
        var filters = new java.util.HashMap<String, Object>();
        if (queue != null) {
            sql.append(" AND queue = :queue");
            filters.put("queue", queue);
        }
        if (status != null) {
            sql.append(" AND status = :status");
            filters.put("status", status);
        }
        if (afterTime != null) {
            sql.append(" AND (created_at, id) < (:created, :id)");
            filters.put("created", afterTime.atOffset(ZoneOffset.UTC));
            filters.put("id", afterId);
        }
        sql.append(" ORDER BY created_at DESC, id DESC LIMIT :limit");
        return jdbc.sql(sql.toString()).params(filters).param("limit", limit)
                .query(JdbcJobRepository::mapJob).list();
    }

    @Override
    public Optional<Job> findById(UUID id) {
        return jdbc.sql(FIND).param("id", id).query(JdbcJobRepository::mapJob).optional();
    }

    @Override
    public Optional<Job> findByIdempotencyKey(String queue, String key) {
        return jdbc.sql("SELECT " + COLUMNS + """
                FROM jobs WHERE queue = :queue AND idempotency_key = :key
                """).param("queue", queue).param("key", key).query(JdbcJobRepository::mapJob).optional();
    }

    @Override
    public List<JobAttempt> findAttempts(UUID jobId) {
        return jdbc.sql("""
                SELECT id, job_id, attempt_no, worker_id, started_at, finished_at, outcome, error
                FROM job_attempts WHERE job_id = :jobId ORDER BY attempt_no ASC
                """).param("jobId", jobId).query((row, index) -> new JobAttempt(
                        row.getLong("id"), row.getObject("job_id", UUID.class), row.getLong("attempt_no"),
                        row.getString("worker_id"), instant(row, "started_at"), instant(row, "finished_at"),
                        row.getString("outcome"), row.getString("error"))).list();
    }

    @Override
    public Optional<Job> claimNext(String queue, String workerId, Duration leaseDuration) {
        var claimed = metrics.timeClaim(() -> jdbc.sql(CLAIM).param("queue", queue).param("worker", workerId)
                .param("duration", leaseDuration.toString()).query(JdbcJobRepository::mapJob).optional());
        claimed.ifPresent(job -> metrics.claimed(job.id(), workerId));
        return claimed;
    }

    @Override
    public int sweepExpired(int batchSize) {
        return sweepTransaction.execute(tx -> {
            var candidates = jdbc.sql(SELECT_EXPIRED).param("batch", batchSize).query((row, index) ->
                    new ExpiredLease(row.getObject("id", UUID.class), row.getObject("lease_id", UUID.class),
                            row.getString("locked_by"))).list();
            int recovered = 0;
            for (var lease : candidates) {
                int changed = jdbc.sql(RECOVER).param("id", lease.id()).param("observedLease", lease.token())
                        .param("worker", lease.worker()).update();
                if (changed == 1) metrics.expired(lease.id(), lease.worker());
                recovered += changed;
            }
            return recovered;
        });
    }

    @Override
    public boolean heartbeat(UUID jobId, UUID leaseId, Duration leaseDuration) {
        double seconds = leaseDuration.getSeconds() + leaseDuration.getNano() / 1_000_000_000d;
        boolean live = jdbc.sql(HEARTBEAT).param("id", jobId).param("lease", leaseId)
                .param("leaseSeconds", seconds).query(UUID.class).optional().isPresent();
        if (!live) metrics.lost(jobId, leaseId, "heartbeat");
        return live;
    }

    @Override
    public boolean complete(UUID jobId, UUID leaseId) {
        return transactions.execute(tx -> recordOutcome(jdbc.sql(COMPLETE + OUTCOME_RECEIPT)
                .param("id", jobId).param("lease", leaseId), jobId, leaseId, "complete"));
    }

    @Override
    public boolean fail(UUID jobId, UUID leaseId, String error, Duration retryDelay, boolean permanent) {
        if (retryDelay.isNegative()) {
            throw new IllegalArgumentException("retry delay must be nonnegative");
        }
        return transactions.execute(tx -> recordOutcome(
                jdbc.sql(FAIL + OUTCOME_RECEIPT).param("id", jobId).param("lease", leaseId).param("error", error)
                        .param("permanent", permanent).param("delay", retryDelay.truncatedTo(ChronoUnit.MICROS).toString()),
                jobId, leaseId, "fail"));
    }

    private static final String OUTCOME_RECEIPT = " RETURNING outcome, worker_id, started_at, finished_at";

    private boolean recordOutcome(JdbcClient.StatementSpec statement, UUID id, UUID lease, String operation) {
        boolean accepted = statement.query((row, index) -> {
            Instant started = instant(row, "started_at");
            metrics.outcome(id, row.getString("worker_id"), row.getString("outcome"),
                    started == null ? null : Duration.between(started, instant(row, "finished_at")));
            return true;
        }).optional().isPresent();
        if (!accepted) metrics.lost(id, lease, operation);
        return accepted;
    }

    @Override
    public Optional<Job> replayDead(UUID jobId) {
        return jdbc.sql(REPLAY).param("id", jobId).query(JdbcJobRepository::mapJob).optional();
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
