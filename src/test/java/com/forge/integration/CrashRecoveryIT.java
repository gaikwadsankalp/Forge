package com.forge.integration;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.forge.domain.EnqueueCommand;
import com.forge.domain.Job;
import com.forge.domain.JobAttempt;
import com.forge.domain.JobStatus;
import com.forge.store.JobRepository;
import com.forge.worker.JobContext;
import com.forge.worker.JobHandler;
import com.forge.worker.RuntimeTestSupport;
import org.junit.jupiter.api.Test;
import org.mockito.AdditionalAnswers;
import org.slf4j.LoggerFactory;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

@TestPropertySource(properties = {"spring.flyway.schemas=t7_crash", "spring.datasource.hikari.schema=t7_crash",
        "forge.api.enabled=false", "forge.worker.poll-min=15ms", "forge.worker.poll-max=80ms",
        "forge.lease.duration=1500ms", "forge.lease.heartbeat-interval=100ms",
        "forge.sweeper.interval=80ms", "forge.sweeper.batch=1"})
@DirtiesContext
class CrashRecoveryIT extends RuntimeTestSupport {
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
        var queue = "crash-" + UUID.randomUUID();
        var job = jobs.insert(new EnqueueCommand(queue, "crash-probe", "{}", 0, null, 2, null));
        var abandoned = new BlockingHandler();
        var replacement = new BlockingHandler();
        // Observe the actual fenced completion returned to A's JobExecutor.
        var late = new CompletableFuture<Boolean>();
        var observed = mock(JobRepository.class, AdditionalAnswers.delegatesTo(jobs));
        doAnswer(call -> {
            boolean accepted = jobs.complete(call.getArgument(0), call.getArgument(1));
            late.complete(accepted);
            return accepted;
        }).when(observed).complete(any(), any());
        try {
            var runtimeA = new TestRuntime(queue, abandoned, observed);
            var a = abandoned.entered.get(4, TimeUnit.SECONDS);
            var initial = read(job);
            assertThat(initial.id()).isEqualTo(a.jobId());
            assertThat(initial.leaseId()).isEqualTo(a.leaseId());
            assertThat(initial.lockedBy()).isEqualTo(runtimeA.worker.getName());
            await().atMost(Duration.ofSeconds(4)).until(() -> read(job).updatedAt().isAfter(initial.startedAt()));
            runtimeA.disconnectSchedulers();
            var original = read(job);
            assertThat(original.attempts()).isOne();
            assertThat(original.totalAttempts()).isOne();
            await().atMost(Duration.ofSeconds(4)).until(() -> jdbc.sql(
                    "SELECT locked_until <= clock_timestamp() FROM jobs WHERE id=:id").param("id", job.id())
                    .query(Boolean.class).single());
            assertThat(read(job)).isEqualTo(original);
            assertThat(jobs.heartbeat(job.id(), a.leaseId(), Duration.ofSeconds(30))).isFalse();
            runtimeA.resumeSweeper();
            var ready = await().atMost(Duration.ofSeconds(4)).until(() -> read(job), row -> row.status() == JobStatus.READY);
            assertThat(ready.attempts()).isOne();
            assertThat(ready.totalAttempts()).isOne();
            assertThat(ready.lockedBy()).isNull();
            assertThat(ready.leaseId()).isNull();
            assertThat(ready.lockedUntil()).isNull();
            var firstHistory = jobs.findAttempts(job.id());
            assertThat(firstHistory).singleElement().satisfies(row -> assertThat(row).isEqualTo(new JobAttempt(
                    row.id(), job.id(), 1, original.lockedBy(), original.startedAt(), ready.updatedAt(), "lease_expired", "lease expired")));

            var runtimeB = new TestRuntime(queue, replacement, jobs);
            var b = replacement.entered.get(4, TimeUnit.SECONDS);
            var claimed = read(job);
            assertThat(b.jobId()).isEqualTo(job.id());
            assertThat(b.leaseId()).isEqualTo(claimed.leaseId()).isNotEqualTo(a.leaseId());
            assertThat(claimed.lockedBy()).isEqualTo(runtimeB.worker.getName()).isNotEqualTo(original.lockedBy());
            assertThat(claimed.attempts()).isEqualTo(2);
            assertThat(claimed.totalAttempts()).isEqualTo(2);
            replacement.release.countDown();
            var done = await().atMost(Duration.ofSeconds(4)).until(() -> read(job), row -> row.status() == JobStatus.SUCCEEDED);
            var durableHistory = jobs.findAttempts(job.id());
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
            assertThat(history).isEqualTo(durableHistory).hasSize(2);
            assertThat(history.getFirst()).isEqualTo(firstHistory.getFirst());
            assertThat(history.getLast()).isEqualTo(new JobAttempt(history.getLast().id(), job.id(), 2,
                    claimed.lockedBy(), claimed.startedAt(), done.finishedAt(), "succeeded", null));
            assertThat(jdbc.sql("SELECT count(*) FROM jobs WHERE queue=:q").param("q", queue).query(Integer.class).single()).isOne();
            LoggerFactory.getLogger(getClass()).info(
                    "Simulated crash job={} old={} lastHeartbeat={} expiredAt={} recovered={} new={} reclaimed={} finished={} history={}",
                    job.id(), a.leaseId(), original.updatedAt(), original.lockedUntil(), ready.updatedAt(),
                    b.leaseId(), claimed.startedAt(), done.finishedAt(), history);
        } finally {
            abandoned.release.countDown();
            replacement.release.countDown();
        }
    }

    private Job read(Job job) {
        return jobs.findById(job.id()).orElseThrow();
    }
}
