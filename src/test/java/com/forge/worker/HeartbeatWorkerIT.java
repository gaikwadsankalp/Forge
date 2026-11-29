package com.forge.worker;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import com.forge.domain.EnqueueCommand;
import com.forge.domain.Job;
import com.forge.domain.JobStatus;
import com.forge.integration.AbstractPostgresIT;
import com.forge.store.JobRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

@TestPropertySource(properties = {"forge.worker.enabled=true", "forge.worker.concurrency=1", "forge.sweeper.interval=1h", "forge.worker.queues=t6-handler",
        "forge.worker.poll-min=15ms", "forge.lease.duration=1500ms", "forge.lease.heartbeat-interval=250ms"})
@Import(HeartbeatWorkerIT.Handlers.class)
@DirtiesContext
class HeartbeatWorkerIT extends AbstractPostgresIT {
    private static final Duration LEASE = Duration.ofMillis(1500);
    private static final Duration TIMEOUT = Duration.ofSeconds(12);
    @Autowired WorkerRuntime runtime;
    @Autowired JobRepository jobs;
    @Autowired JdbcClient jdbc;
    @Autowired Probe probe;
    @MockitoSpyBean HeartbeatManager manager;

    @TestConfiguration(proxyBeanMethods = false)
    static class Handlers {
        @Bean
        Probe lossProbe() {
            return new Probe();
        }
    }

    static class Probe implements JobHandler {
        final CompletableFuture<JobContext> entered = new CompletableFuture<>();
        final CompletableFuture<Boolean> interrupted = new CompletableFuture<>();

        public String kind() {
            return "loss-probe";
        }

        public void handle(JobContext ctx) {
            entered.complete(ctx);
            await().pollInSameThread().pollInterval(Duration.ofMillis(20)).atMost(TIMEOUT).until(() -> ctx.leaseLost().get());
            interrupted.complete(Thread.currentThread().isInterrupted());
        }
    }

    private Job enqueue(String kind, String payload) {
        return jobs.insert(new EnqueueCommand("t6-handler", kind, payload, 0, null, 1, null));
    }

    @AfterEach
    void stop() {
        var threads = Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.getName().startsWith("forge-")).toList();
        assertThat(threads).hasSize(3);
        assertThat(threads).filteredOn(t -> t.getName().equals("forge-sweeper")).hasSize(1);
        runtime.stop();
        assertThat(threads).noneMatch(Thread::isAlive);
    }

    @Test
    void sleepStaysLiveBeyondOriginalDeadline() {
        runtime.start();
        var job = enqueue("sleep", "{\"ms\":5000}");
        // Read the actual row returned by the claim, even if the first tick has already renewed it.
        var registered = ArgumentCaptor.forClass(RunningJob.class);
        verify(manager, timeout(5000)).register(registered.capture());
        var initial = registered.getValue().claim;
        assertThat(initial.id()).isEqualTo(job.id());
        assertThat(initial.status()).isEqualTo(JobStatus.RUNNING);
        assertThat(initial.leaseId()).isNotNull();
        assertThat(initial.lockedUntil()).isEqualTo(initial.startedAt().plus(LEASE));
        var observed = new ArrayList<Instant>();
        observed.add(initial.lockedUntil());
        await().pollInterval(Duration.ofMillis(25)).atMost(TIMEOUT).until(() -> {
            var row = jobs.findById(job.id()).orElseThrow();
            if (row.status() == JobStatus.SUCCEEDED) {
                return true;
            }
            assertThat(row.status()).isEqualTo(JobStatus.RUNNING);
            assertThat(row.leaseId()).isEqualTo(initial.leaseId());
            assertThat(row.lockedUntil()).isEqualTo(row.updatedAt().plus(LEASE));
            if (!row.lockedUntil().equals(observed.getLast())) {
                assertThat(row.lockedUntil()).isAfter(observed.getLast());
                observed.add(row.lockedUntil());
            }
            return false;
        });
        assertThat(observed).hasSizeGreaterThanOrEqualTo(3);
        assertThat(observed.getLast().minus(LEASE)).isAfter(initial.lockedUntil());
        var done = jobs.findById(job.id()).orElseThrow();
        assertThat(done.attempts()).isOne();
        assertThat(done.totalAttempts()).isOne();
        assertThat(done.leaseId()).isNull();
        assertThat(done.lockedBy()).isNull();
        assertThat(done.lockedUntil()).isNull();
        assertThat(jobs.findAttempts(job.id())).singleElement().satisfies(attempt -> {
            assertThat(attempt.outcome()).isEqualTo("succeeded");
            assertThat(attempt.attemptNo()).isOne();
            assertThat(attempt.finishedAt()).isEqualTo(done.finishedAt());
            assertThat(attempt.startedAt()).isEqualTo(initial.startedAt());
        });
        var runtime = Duration.between(initial.startedAt(), done.finishedAt());
        assertThat(runtime).isGreaterThanOrEqualTo(Duration.ofSeconds(5));
        LoggerFactory.getLogger(getClass()).info("Sleep lease={} runtime={} deadlines={}", initial.leaseId(), runtime, observed);
    }

    @Test
    void confirmedLossReachesHandlerAndWorkerContinues() throws Exception {
        runtime.start();
        var old = enqueue("loss-probe", "{}");
        var ctx = probe.entered.get(5, TimeUnit.SECONDS);
        assertThat(ctx.leaseLost().get()).isFalse();
        var replacement = UUID.randomUUID();
        assertThat(jdbc.sql("UPDATE jobs SET lease_id=:new WHERE id=:id AND lease_id=:old")
                .param("new", replacement).param("id", old.id()).param("old", ctx.leaseId()).update()).isOne();
        var fenced = jobs.findById(old.id()).orElseThrow();
        assertThat(probe.interrupted.get(5, TimeUnit.SECONDS)).isFalse();
        assertThat(ctx.leaseLost().get()).isTrue();
        var next = enqueue("echo", "{}");
        await().atMost(TIMEOUT).until(() -> jobs.findById(next.id()).orElseThrow().status() == JobStatus.SUCCEEDED);
        assertThat(jobs.findById(old.id())).contains(fenced);
        assertThat(jobs.findAttempts(old.id())).isEmpty();
        var removed = ArgumentCaptor.forClass(RunningJob.class);
        verify(manager, atLeastOnce()).deregister(removed.capture());
        assertThat(removed.getAllValues()).filteredOn(run -> run.claim.id().equals(old.id())).singleElement()
                .satisfies(run -> assertThat(run.claim.leaseId()).isEqualTo(ctx.leaseId()));
    }
}
