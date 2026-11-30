package com.forge.concurrency;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.forge.domain.EnqueueCommand;
import com.forge.worker.JobContext;
import com.forge.worker.RuntimeTestSupport;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@TestPropertySource(properties = {"spring.flyway.schemas=t11_multi", "spring.datasource.hikari.schema=t11_multi",
        "spring.datasource.hikari.maximum-pool-size=28", "forge.worker.poll-min=10ms", "forge.worker.poll-max=100ms",
        "forge.lease.duration=10s", "forge.lease.heartbeat-interval=200ms", "forge.sweeper.interval=250ms"})
@DirtiesContext
@ExtendWith(OutputCaptureExtension.class)
class MultiRuntimeIT extends RuntimeTestSupport {
    private static final int RUNTIMES = 8;
    private static final int JOBS = 10_000;
    @Autowired TransactionTemplate transactions;
    private ExecutionLedger ledger;
    private final String queue = "multi-" + UUID.randomUUID();

    @BeforeAll
    static void createLedger(@Autowired JdbcClient jdbc) {
        assertThat(jdbc.sql("SELECT current_schema()").query(String.class).single()).isEqualTo("t11_multi");
        assertThat(jdbc.sql("SELECT checksum FROM flyway_schema_history WHERE version IS NOT NULL ORDER BY installed_rank")
                .query(Integer.class).list()).containsExactly(-427409596, 19791880);
        new ExecutionLedger(jdbc).create();
    }

    @BeforeEach
    void freshLedger() {
        jdbc.sql("TRUNCATE execution_ledger").update();
        ledger = new ExecutionLedger(jdbc);
    }

    @Test
    void recordsDuplicateInvocationsAndDistinguishesConcurrentFromSequentialRuns() throws Exception {
        var handler = new LedgerHandler(ledger, 2);
        var concurrent = context();
        var sequential = context();
        try (var threads = Executors.newFixedThreadPool(2)) {
            var first = threads.submit(() -> { handler.handle(concurrent); return true; });
            var second = threads.submit(() -> { handler.handle(concurrent); return true; });
            try {
                assertThat(handler.entered.await(5, TimeUnit.SECONDS)).isTrue();
                assertThat(ledger.overlaps()).containsExactly(concurrent.jobId());
            } finally {
                handler.release.countDown();
            }
            assertThat(first.get(5, TimeUnit.SECONDS)).isTrue();
            assertThat(second.get(5, TimeUnit.SECONDS)).isTrue();
        }
        handler.handle(sequential);
        handler.handle(sequential);
        assertThat(count("SELECT count(*) FROM execution_ledger")).isEqualTo(4);
        assertThat(ledger.duplicates()).containsExactlyInAnyOrder(concurrent.jobId(), sequential.jobId());
        assertThat(ledger.overlaps()).containsExactly(concurrent.jobId());
    }

    private JobContext context() {
        return new JobContext(UUID.randomUUID(), "ledger", "{}", 1, UUID.randomUUID(), () -> false);
    }

    @Test
    void eightRuntimesProcessTenThousandJobs(CapturedOutput output) throws Exception {
        assertThat(pool.getMaximumPoolSize()).isEqualTo(28);
        var sentinel = jobs.insert(new EnqueueCommand(queue + "-outside", "ledger", "{}", 0, null, 2, null));
        var handler = new LedgerHandler(ledger, RUNTIMES);
        var runtimes = new ArrayList<TestRuntime>();
        Set<UUID> originals;
        try {
            for (int i = 0; i < RUNTIMES; i++) {
                runtimes.add(new TestRuntime(queue, handler, jobs));
            }
            var workers = runtimes.stream().map(r -> r.worker).toList();
            assertThat(workers).hasSize(RUNTIMES).doesNotHaveDuplicates().noneMatch(Thread::isVirtual);
            var names = workers.stream().map(Thread::getName).toList();
            assertThat(names).doesNotHaveDuplicates().allMatch(n -> n.matches("forge-[0-9a-f-]{36}-worker-1"));

            originals = transactions.execute(tx -> {
                var ids = new HashSet<UUID>();
                var command = new EnqueueCommand(queue, handler.kind(), "{}", 0, null, 3, null);
                for (int i = 0; i < JOBS; i++) {
                    ids.add(jobs.insert(command).id());
                }
                return ids;
            });
            assertThat(originals).hasSize(JOBS);
            assertThat(handler.entered.await(20, TimeUnit.SECONDS)).as("eight handler entries").isTrue();
            assertThat(handler.threads).containsExactlyInAnyOrderElementsOf(workers);
            assertThat(count("SELECT count(*) FROM execution_ledger WHERE exited_at IS NULL")).isEqualTo(RUNTIMES);
            assertThat(count("SELECT count(DISTINCT lease_id) FROM execution_ledger")).isEqualTo(RUNTIMES);
            assertThat(count("SELECT count(DISTINCT job_id) FROM execution_ledger")).isEqualTo(RUNTIMES);
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(jdbc.sql("""
                    SELECT l.worker_id FROM execution_ledger l JOIN jobs j ON j.id=l.job_id
                    WHERE j.queue=:queue AND j.status='running' AND j.lease_id=l.lease_id AND j.locked_by=l.worker_id
                      AND j.updated_at>j.started_at AND j.locked_until>clock_timestamp() AND l.exited_at IS NULL
                    """).param("queue", queue).query(String.class).list()).containsExactlyInAnyOrderElementsOf(names));
        } finally {
            handler.release.countDown();
        }

        await().atMost(Duration.ofMinutes(3)).failFast("ledger handler failed", () -> {
            if (handler.failure.get() != null) {
                throw new AssertionError("Ledger recording failed", handler.failure.get());
            }
        }).untilAsserted(() -> assertThat(jdbc.sql("SELECT count(*) FROM jobs WHERE queue=:q AND status='succeeded'")
                .param("q", queue).query(Integer.class).single()).isEqualTo(JOBS));
        assertThat(jdbc.sql("SELECT id FROM jobs WHERE queue=:q").param("q", queue).query(UUID.class).set())
                .isEqualTo(originals);
        assertThat(jdbc.sql("""
                SELECT id FROM jobs WHERE queue=:q AND status='succeeded' AND attempts=1 AND total_attempts=1
                  AND lease_id IS NULL AND locked_by IS NULL AND locked_until IS NULL AND finished_at>=started_at
                """).param("q", queue).query(UUID.class).set()).isEqualTo(originals);

        assertThat(count("SELECT count(*) FROM execution_ledger")).isEqualTo(JOBS);
        assertThat(jdbc.sql("SELECT DISTINCT job_id FROM execution_ledger").query(UUID.class).set()).isEqualTo(originals);
        assertThat(ledger.duplicates()).isEmpty();
        assertThat(ledger.overlaps()).isEmpty();
        assertThat(count("SELECT count(*) FROM execution_ledger WHERE exited_at IS NULL OR exited_at<entered_at")).isZero();
        assertThat(jdbc.sql("""
                SELECT count(*) FROM job_attempts a JOIN jobs j ON j.id=a.job_id WHERE j.queue=:q
                """).param("q", queue).query(Integer.class).single()).isEqualTo(JOBS);
        assertThat(jdbc.sql("""
                SELECT a.job_id FROM job_attempts a JOIN execution_ledger l ON l.job_id=a.job_id
                JOIN jobs j ON j.id=a.job_id WHERE j.queue=:q AND a.outcome='succeeded' AND a.attempt_no=1
                  AND a.worker_id=l.worker_id AND a.started_at=j.started_at AND a.finished_at=j.finished_at
                """).param("q", queue).query(UUID.class).set()).isEqualTo(originals);
        assertThat(jobs.findById(sentinel.id())).contains(sentinel);
        assertThat(jobs.findAttempts(sentinel.id())).isEmpty();
        var participants = jdbc.sql("""
                SELECT worker_id,count(*) AS calls FROM execution_ledger GROUP BY worker_id ORDER BY worker_id
                """).query().listOfRows();
        assertThat(participants).extracting(p -> p.get("worker_id"))
                .containsExactlyInAnyOrderElementsOf(runtimes.stream().map(r -> r.worker.getName()).toList());
        assertThat(handler.failure.get()).isNull();
        assertThat(output.getAll()).doesNotContain("repository operation failed", "Handler failed for job", "Lease lost:",
                "Heartbeat failed", "Expired-job sweep failed", "Exception in thread");
        LoggerFactory.getLogger(getClass()).info("Verified jobs={} calls={} distinct={} duplicates=0 overlaps=0 participants={}",
                originals.size(), count("SELECT count(*) FROM execution_ledger"),
                count("SELECT count(DISTINCT job_id) FROM execution_ledger"), participants);
    }

    private int count(String sql) {
        return jdbc.sql(sql).query(Integer.class).single();
    }
}
