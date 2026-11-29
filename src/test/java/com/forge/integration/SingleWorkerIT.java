package com.forge.integration;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.forge.domain.EnqueueCommand;
import com.forge.domain.Job;
import com.forge.domain.JobStatus;
import com.forge.service.EnqueueService;
import com.forge.store.JobRepository;
import com.forge.worker.ClaimLoop;
import com.forge.worker.WorkerRuntime;
import com.forge.worker.JobContext;
import com.forge.worker.JobHandler;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestReporter;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(SingleWorkerIT.Handlers.class)
@TestPropertySource(properties = {"forge.worker.enabled=true", "forge.worker.concurrency=1", "forge.sweeper.interval=1h", "forge.retry.cap=1ns", "forge.worker.queues=t4-bulk,t4-probe",
        "forge.worker.poll-min=20ms", "logging.level.com.forge.worker.handlers.EchoHandler=WARN"})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class SingleWorkerIT extends AbstractPostgresIT {
    @TestConfiguration(proxyBeanMethods = false)
    static class Handlers {
        @Bean
        Probe probe() {
            return new Probe();
        }
    }

    static class Probe implements JobHandler {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        Thread thread;
        boolean transaction;
        boolean boundResources;
        JobContext received;

        @Override
        public String kind() {
            return "probe";
        }

        @Override
        public void handle(JobContext context) throws InterruptedException {
            thread = Thread.currentThread();
            transaction = TransactionSynchronizationManager.isActualTransactionActive();
            boundResources = !TransactionSynchronizationManager.getResourceMap().isEmpty();
            received = context;
            entered.countDown();
            if (!release.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("test probe timed out");
            }
        }
    }

    @Autowired WorkerRuntime runtime;
    @Autowired Probe probe;
    @Autowired EnqueueService enqueue;
    @Autowired JobRepository jobs;
    @Autowired JdbcClient jdbc;

    @AfterEach
    void stop() {
        runtime.stop();
        assertThat(runtime.isRunning()).isFalse();
    }

    private Job enqueue(String queue, String kind, String payload, int max) {
        return enqueue.enqueue(new EnqueueCommand(queue, kind, payload, 0, null, max, null)).job();
    }

    @Test
    void idleLoopSleepsAndStops() {
        runtime.start();
        await().atMost(Duration.ofSeconds(5)).until(() -> Thread.getAllStackTraces().entrySet().stream()
                .anyMatch(entry -> entry.getKey().getState() == Thread.State.TIMED_WAITING
                        && java.util.Arrays.stream(entry.getValue()).anyMatch(frame ->
                        frame.getClassName().equals(ClaimLoop.class.getName()) && frame.getMethodName().equals("run"))));
        runtime.stop();
        assertThat(runtime.isRunning()).isFalse();
    }

    @Test
    void handlerRunsOnOnePlatformThreadAfterClaimHasCommitted() throws Exception {
        runtime.start();
        Job job = enqueue("t4-probe", "probe", "{}", 1);
        try {
            assertThat(probe.entered.await(8, TimeUnit.SECONDS)).isTrue();
            assertThat(probe.thread.isVirtual()).isFalse();
            assertThat(probe.transaction).isFalse();
            assertThat(probe.boundResources).isFalse();
            assertThat(probe.received.jobId()).isEqualTo(job.id());
            assertThat(probe.received.attempt()).isOne();
            assertThat(probe.received.leaseLost().get()).isFalse();
            // An independent connection can see and lock the claim while handle() is blocked.
            assertThat(jdbc.sql("""
                    SELECT locked_by FROM jobs WHERE id=:id AND lease_id=:lease AND status='running' FOR UPDATE NOWAIT
                    """).param("id", job.id()).param("lease", probe.received.leaseId()).query(String.class).single())
                    .isEqualTo(probe.thread.getName());
        } finally {
            probe.release.countDown();
        }
        await().atMost(Duration.ofSeconds(8)).until(() -> jobs.findById(job.id()).orElseThrow().status() == JobStatus.SUCCEEDED);
        runtime.stop();
        assertThat(probe.thread.isAlive()).isFalse();
    }

    @Test
    void failureRetriesToExhaustionAndPollingContinues() {
        runtime.start();
        Job bad = enqueue("t4-probe", "sleep", "{\"ms\":-1}", 2);
        await().atMost(Duration.ofSeconds(8)).untilAsserted(() -> {
            var dead = jobs.findById(bad.id()).orElseThrow();
            assertThat(dead.status()).isEqualTo(JobStatus.DEAD);
            assertThat(dead.attempts()).isEqualTo(2);
            assertThat(dead.totalAttempts()).isEqualTo(2);
            assertThat(dead.lastError()).isEqualTo("sleep requires a nonnegative integer ms");
            assertThat(dead.finishedAt()).isNotNull();
            assertThat(dead.leaseId()).isNull();
            assertThat(dead.lockedUntil()).isNull();
            assertThat(dead.lockedBy()).isNull();
        });
        assertThat(jobs.findAttempts(bad.id())).extracting("outcome").containsExactly("failed_retry", "failed_dead");
        Job good = enqueue("t4-probe", "sleep", "{\"ms\":3}", 1);
        await().atMost(Duration.ofSeconds(8)).until(() -> jobs.findById(good.id()).orElseThrow().status() == JobStatus.SUCCEEDED);
    }

    @Test
    void drainsOneThousandJobs(TestReporter reporter) {
        runtime.stop();
        for (int i = 0; i < 1000; i++) {
            enqueue("t4-bulk", "echo", "{}", 2);
        }
        assertThat(jdbc.sql("SELECT count(*) FROM jobs WHERE queue='t4-bulk' AND status='ready'")
                .query(Integer.class).single()).isEqualTo(1000);
        runtime.start();
        await().atMost(Duration.ofSeconds(90)).untilAsserted(() ->
                assertThat(jdbc.sql("SELECT count(*) FROM jobs WHERE queue='t4-bulk' AND status='succeeded'")
                        .query(Integer.class).single()).isEqualTo(1000));
        var workerThreads = Thread.getAllStackTraces().keySet().stream()
                .filter(thread -> thread.getName().startsWith("forge-")).toList();
        assertThat(workerThreads).hasSize(3).allMatch(thread -> !thread.isVirtual());
        assertThat(workerThreads).filteredOn(thread -> thread.getName().equals("forge-sweeper")).hasSize(1);
        assertThat(workerThreads).filteredOn(thread -> thread.getName().equals("forge-heartbeat")).hasSize(1);
        assertThat(workerThreads).filteredOn(thread -> thread.getName().matches("forge-[0-9a-f-]{36}-worker-1")).hasSize(1);
        runtime.stop();
        assertThat(workerThreads).noneMatch(Thread::isAlive);
        var counts = jdbc.sql("""
                SELECT count(*), count(*) FILTER (WHERE status='succeeded' AND attempts=1 AND total_attempts=1
                  AND lease_id IS NULL AND locked_by IS NULL AND locked_until IS NULL AND finished_at IS NOT NULL),
                  count(*) FILTER (WHERE status='ready'), count(*) FILTER (WHERE status='running'),
                  count(*) FILTER (WHERE status='dead')
                FROM jobs WHERE queue='t4-bulk'
                """).query((r, i) -> List.of(r.getInt(1), r.getInt(2), r.getInt(3), r.getInt(4), r.getInt(5))).single();
        assertThat(counts).containsExactly(1000, 1000, 0, 0, 0);
        assertThat(jdbc.sql("""
                SELECT count(*) FROM job_attempts a JOIN jobs j ON j.id=a.job_id WHERE j.queue='t4-bulk'
                """).query(Long.class).single()).isEqualTo(1000);
        assertThat(jdbc.sql("""
                SELECT count(DISTINCT j.id) FROM jobs j JOIN job_attempts a ON a.job_id=j.id
                WHERE j.queue='t4-bulk' AND a.attempt_no=1 AND a.outcome='succeeded'
                  AND a.finished_at=j.finished_at AND a.started_at=j.started_at
                """).query(Long.class).single()).isEqualTo(1000);
        reporter.publishEntry("total/succeeded-with-valid-metadata/ready/running/dead", counts.toString());
    }
}
