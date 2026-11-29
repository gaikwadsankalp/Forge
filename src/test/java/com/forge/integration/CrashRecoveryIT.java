package com.forge.integration;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.forge.domain.EnqueueCommand;
import com.forge.domain.Job;
import com.forge.domain.JobAttempt;
import com.forge.domain.JobStatus;
import com.forge.reliability.LeaseSweeper;
import com.forge.store.JobRepository;
import com.forge.worker.WorkerRuntime;
import com.forge.worker.JobContext;
import com.forge.worker.JobHandler;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Import(CrashRecoveryIT.Handlers.class)
@TestPropertySource(properties = {"spring.flyway.schemas=t7_crash", "spring.datasource.hikari.schema=t7_crash",
        "forge.api.enabled=false", "forge.worker.enabled=true", "forge.worker.concurrency=1", "forge.worker.queues=t7-crash",
        "forge.worker.poll-min=15ms", "forge.sweeper.interval=80ms", "forge.sweeper.batch=1"})
@DirtiesContext
class CrashRecoveryIT extends AbstractPostgresIT {
    @Autowired JobRepository jobs;
    @Autowired JdbcClient jdbc;
    @Autowired LeaseSweeper sweeper;
    @Autowired WorkerRuntime runtime;
    @Autowired BlockingHandler replacement;

    @TestConfiguration(proxyBeanMethods = false)
    static class Handlers {
        @Bean
        BlockingHandler replacementHandler() {
            return new BlockingHandler();
        }
    }

    static class BlockingHandler implements JobHandler {
        final CompletableFuture<JobContext> entered = new CompletableFuture<>();
        final CountDownLatch release = new CountDownLatch(1);

        public String kind() {
            return "crash-probe";
        }

        public void handle(JobContext ctx) throws InterruptedException {
            entered.complete(ctx);
            if (!release.await(15, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Fixture handler timed out");
            }
        }
    }

    @Test
    void scheduledSweepRecoversAbandonedExecutionAndFencesLateResult() throws Exception {
        // Start B's claim loop only after independently observing the committed ready state.
        runtime.stop();
        var job = jobs.insert(new EnqueueCommand("t7-crash", "crash-probe", "{}", 0, null, 2, null));
        var abandoned = new BlockingHandler();
        try (var pool = Executors.newSingleThreadExecutor()) {
            var late = pool.submit(() -> {
                var a = jobs.claimNext(job.queue(), "worker-a", Duration.ofSeconds(5)).orElseThrow();
                abandoned.handle(new JobContext(a.id(), a.kind(), a.payloadJson(), a.attempts(), a.leaseId(), () -> false));
                return jobs.complete(a.id(), a.leaseId());
            });
            try {
                var a = abandoned.entered.get(4, TimeUnit.SECONDS);
                // A's handler stays blocked. Its test-controlled heartbeat source stops after this renewal.
                assertThat(jobs.heartbeat(job.id(), a.leaseId(), Duration.ofMillis(400))).isTrue();
                var original = read(job);
                assertThat(original.attempts()).isOne();
                assertThat(original.totalAttempts()).isOne();
                await().atMost(Duration.ofSeconds(4)).until(() -> jdbc.sql(
                        "SELECT locked_until <= clock_timestamp() FROM jobs WHERE id=:id").param("id", job.id())
                        .query(Boolean.class).single());
                assertThat(read(job)).isEqualTo(original);
                sweeper.start();
                var ready = await().atMost(Duration.ofSeconds(4)).until(() -> read(job), row -> row.status() == JobStatus.READY);
                assertThat(ready.attempts()).isOne();
                assertThat(ready.totalAttempts()).isOne();
                assertThat(ready.lockedBy()).isNull();
                assertThat(ready.leaseId()).isNull();
                assertThat(ready.lockedUntil()).isNull();
                var firstHistory = jobs.findAttempts(job.id());
                assertThat(firstHistory).singleElement().satisfies(row -> assertThat(row).isEqualTo(new JobAttempt(
                        row.id(), job.id(), 1, "worker-a", original.startedAt(), ready.updatedAt(), "lease_expired", "lease expired")));

                runtime.start();
                var b = replacement.entered.get(4, TimeUnit.SECONDS);
                var claimed = read(job);
                assertThat(b.jobId()).isEqualTo(job.id());
                assertThat(b.leaseId()).isEqualTo(claimed.leaseId()).isNotEqualTo(a.leaseId());
                assertThat(claimed.attempts()).isEqualTo(2);
                assertThat(claimed.totalAttempts()).isEqualTo(2);
                replacement.release.countDown();
                var done = await().atMost(Duration.ofSeconds(4)).until(() -> read(job), row -> row.status() == JobStatus.SUCCEEDED);
                abandoned.release.countDown();
                assertThat(late.get(4, TimeUnit.SECONDS)).isFalse();
                assertThat(jobs.heartbeat(job.id(), a.leaseId(), Duration.ofSeconds(30))).isFalse();
                assertThat(jobs.fail(job.id(), a.leaseId(), "late", Duration.ZERO, false)).isFalse();
                assertThat(read(job)).isEqualTo(done);
                assertThat(done.leaseId()).isNull();
                assertThat(done.lockedBy()).isNull();
                assertThat(done.lockedUntil()).isNull();
                assertThat(done.attempts()).isEqualTo(2);
                assertThat(done.totalAttempts()).isEqualTo(2);
                var history = jobs.findAttempts(job.id());
                assertThat(history).hasSize(2);
                assertThat(history.getFirst()).isEqualTo(firstHistory.getFirst());
                assertThat(history.getLast()).isEqualTo(new JobAttempt(history.getLast().id(), job.id(), 2,
                        claimed.lockedBy(), claimed.startedAt(), done.finishedAt(), "succeeded", null));
                assertThat(jdbc.sql("SELECT count(*) FROM jobs WHERE queue='t7-crash'").query(Integer.class).single()).isOne();
                LoggerFactory.getLogger(getClass()).info(
                        "Simulated crash job={} old={} lastHeartbeat={} expiredAt={} recovered={} new={} reclaimed={} finished={} history={}",
                        job.id(), a.leaseId(), original.updatedAt(), original.lockedUntil(), ready.updatedAt(),
                        b.leaseId(), claimed.startedAt(), done.finishedAt(), history);
            } finally {
                abandoned.release.countDown();
                replacement.release.countDown();
                runtime.stop();
                sweeper.stop();
            }
        }
    }

    private Job read(Job job) {
        return jobs.findById(job.id()).orElseThrow();
    }
}
