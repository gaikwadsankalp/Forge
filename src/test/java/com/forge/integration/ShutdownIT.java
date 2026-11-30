package com.forge.integration;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.random.RandomGenerator;

import com.forge.config.ForgeProperties;
import com.forge.domain.EnqueueCommand;
import com.forge.domain.Job;
import com.forge.domain.JobAttempt;
import com.forge.domain.JobStatus;
import com.forge.reliability.BackoffCalculator;
import com.forge.reliability.LeaseSweeper;
import com.forge.store.JobRepository;
import com.forge.worker.HandlerRegistry;
import com.forge.worker.HeartbeatManager;
import com.forge.worker.JobContext;
import com.forge.worker.JobHandler;
import com.forge.worker.WorkerRuntime;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.AdditionalAnswers;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.PlatformTransactionManager;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@TestPropertySource(properties = {"spring.flyway.schemas=t10_shutdown", "spring.datasource.hikari.schema=t10_shutdown"})
class ShutdownIT extends AbstractPostgresIT {
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final Duration LEASE = Duration.ofMillis(750);
    private final String queue = "shutdown-" + UUID.randomUUID();
    private final CountDownLatch release = new CountDownLatch(1);
    private final List<WorkerRuntime> runtimes = new ArrayList<>();
    @Autowired JobRepository jobs;
    @Autowired JdbcClient jdbc;
    @Autowired PlatformTransactionManager transactions;
    @Autowired BackoffCalculator backoff;
    @Autowired RandomGenerator random;

    @FunctionalInterface
    interface Handler {
        void handle(JobContext ctx) throws Exception;
    }

    private WorkerRuntime start(int workers, int drainMs, int maxMs, JobRepository repository, Handler action) {
        JobHandler handler = new JobHandler() {
            public String kind() { return "probe"; }
            public void handle(JobContext ctx) throws Exception { action.handle(ctx); }
        };
        var interval = Duration.ofMillis(40);
        var config = new ForgeProperties(null, new ForgeProperties.Worker(true, List.of(queue), workers,
                interval, interval, Duration.ofMillis(drainMs)), new ForgeProperties.Lease(LEASE, interval,
                Duration.ofMillis(maxMs)), new ForgeProperties.Sweeper(interval, 10), null);
        var runtime = new WorkerRuntime(repository, config, transactions, new HandlerRegistry(List.of(handler)),
                new HeartbeatManager(repository, config), new LeaseSweeper(repository, config), backoff, random);
        runtimes.add(runtime);
        runtime.start();
        return runtime;
    }

    private Job submit() {
        return jobs.insert(new EnqueueCommand(queue, "probe", "{}", 0, null, 2, null));
    }

    private Job row(Job job) {
        return jobs.findById(job.id()).orElseThrow();
    }

    private void waitFor(CountDownLatch latch) throws InterruptedException {
        assertThat(latch.await(15, TimeUnit.SECONDS)).isTrue();
    }

    private CompletableFuture<Void> stop(WorkerRuntime runtime) {
        var ended = new CompletableFuture<Void>();
        runtime.stop(() -> assertThat(ended.complete(null)).isTrue());
        return ended;
    }

    private List<Thread> ownedThreads() {
        return Thread.getAllStackTraces().keySet().stream().filter(t -> t.getName().startsWith("forge-")).toList();
    }

    @AfterEach
    void cleanup() {
        release.countDown();
        runtimes.forEach(WorkerRuntime::stop);
        await().atMost(WAIT).until(() -> ownedThreads().isEmpty());
    }

    private void succeeded(Job job, String... outcomes) {
        var result = row(job);
        assertThat(result.status()).isEqualTo(JobStatus.SUCCEEDED);
        assertThat(result.attempts()).isEqualTo(outcomes.length);
        assertThat(result.totalAttempts()).isEqualTo(outcomes.length);
        assertThat(result.leaseId()).isNull();
        assertThat(result.lockedUntil()).isNull();
        assertThat(result.lockedBy()).isNull();
        assertThat(result.finishedAt()).isNotNull();
        var history = jobs.findAttempts(job.id());
        assertThat(history).extracting(JobAttempt::outcome).containsExactly(outcomes);
        for (int i = 0; i < history.size(); i++) {
            assertThat(history.get(i).attemptNo()).isEqualTo(i + 1);
        }
    }

    @Test
    void drainsFourJobsWithRenewalsAndLeavesQueuedWorkUntouched() throws Exception {
        var active = List.of(submit(), submit(), submit(), submit());
        var calls = ConcurrentHashMap.<UUID>newKeySet();
        var entered = new CountDownLatch(4);
        var runtime = start(4, 8000, 15000, jobs, ctx -> {
            assertThat(calls.add(ctx.jobId())).isTrue();
            entered.countDown();
            waitFor(release);
        });
        waitFor(entered);
        var initial = active.stream().map(this::row).toList();
        assertThat(initial).allMatch(j -> j.status() == JobStatus.RUNNING);
        var pending = List.of(submit(), submit());
        var threads = ownedThreads();
        long start = System.nanoTime();
        var stopped = stop(runtime);
        var secondStop = stop(runtime);
        await().atMost(WAIT).untilAsserted(() -> {
            for (var claim : initial) {
                var renewed = row(claim);
                assertThat(renewed.leaseId()).isEqualTo(claim.leaseId());
                assertThat(renewed.updatedAt()).isAfter(claim.lockedUntil());
            }
        });
        long releaseMs = elapsedMs(start);
        assertThat(stopped.isDone()).isFalse();
        release.countDown();
        stopped.get(5, TimeUnit.SECONDS);
        secondStop.get(5, TimeUnit.SECONDS);
        long endMs = elapsedMs(start);
        assertThat(endMs).isLessThan(8000);
        assertThat(runtime.isRunning()).isFalse();
        assertThat(threads).hasSize(6).noneMatch(Thread::isAlive);
        assertThat(calls).hasSize(4);
        active.forEach(job -> succeeded(job, "succeeded"));
        pending.forEach(job -> assertThat(row(job)).isEqualTo(job));
        LoggerFactory.getLogger(getClass()).info("Graceful drain releasedMs={} stoppedMs={} firstClaim={} token={} finished={}",
                releaseMs, endMs, initial.getFirst().startedAt(), initial.getFirst().leaseId(), row(initial.getFirst()).finishedAt());
    }

    private long elapsedMs(long start) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
    }

    private JobRepository delegate() {
        return mock(JobRepository.class, AdditionalAnswers.delegatesTo(jobs));
    }

    @Test
    void interruptsAfterOneDrainBudgetAndPersistsRetryableOutcomes() throws Exception {
        var repository = delegate();
        var failNext = new AtomicBoolean();
        var injected = new CountDownLatch(1);
        doAnswer(call -> {
            if (failNext.compareAndSet(true, false)) {
                injected.countDown();
                throw new TransientDataAccessResourceException("draining heartbeat");
            }
            return jobs.heartbeat(call.getArgument(0), call.getArgument(1), call.getArgument(2));
        }).when(repository).heartbeat(any(), any(), any());
        var active = List.of(submit(), submit());
        var entered = new CountDownLatch(2);
        var interrupts = new ConcurrentHashMap<UUID, Long>();
        var runtime = start(2, 650, 10000, repository, ctx -> {
            entered.countDown();
            try {
                waitFor(release);
            } catch (InterruptedException ex) {
                interrupts.put(ctx.jobId(), System.nanoTime());
                throw ex;
            }
        });
        waitFor(entered);
        var pending = submit();
        var initial = active.stream().map(this::row).toList();
        long start = System.nanoTime();
        var stopped = stop(runtime);
        failNext.set(true);
        waitFor(injected);
        await().pollInterval(Duration.ofMillis(10)).atMost(WAIT).until(() ->
                initial.stream().allMatch(j -> row(j).lockedUntil().isAfter(j.lockedUntil())));
        stopped.get(4, TimeUnit.SECONDS);
        assertThat(interrupts).hasSize(2);
        var times = interrupts.values().stream().map(t -> TimeUnit.NANOSECONDS.toMillis(t - start)).toList();
        assertThat(times).allMatch(t -> t >= 649 && t < 3000);
        for (var job : active) {
            assertThat(row(job).status()).isEqualTo(JobStatus.READY);
            assertThat(row(job).attempts()).isOne();
            assertThat(jobs.findAttempts(job.id())).extracting(JobAttempt::outcome).containsExactly("failed_retry");
        }
        assertThat(row(pending)).isEqualTo(pending);
        LoggerFactory.getLogger(getClass()).info("Forced drain budgetMs=650 interruptMs={} stoppedMs={}", times, elapsedMs(start));
    }

    private void ignoreFirstInterrupt(CountDownLatch entered, CountDownLatch interrupted) throws InterruptedException {
        entered.countDown();
        try {
            waitFor(release);
        } catch (InterruptedException ex) {
            interrupted.countDown();
            waitFor(release);
        }
    }

    @Test
    void unfinishedShutdownLeaseIsRecoveredByAnotherRuntime() throws Exception {
        var job = submit();
        var entered = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        var a = start(1, 200, 10000, jobs, ctx -> ignoreFirstInterrupt(entered, interrupted));
        waitFor(entered);
        var claim = row(job);
        var stopped = stop(a);
        waitFor(interrupted);
        await().atMost(WAIT).until(() -> ownedThreads().stream().noneMatch(t -> t.getName().equals("forge-heartbeat")));
        var lastRenewal = row(job);
        await().atMost(WAIT).until(() -> jdbc.sql("SELECT locked_until <= clock_timestamp() FROM jobs WHERE id=:id")
                .param("id", job.id()).query(Boolean.class).single());
        assertThat(row(job).lockedUntil()).isEqualTo(lastRenewal.lockedUntil());
        var newToken = new CompletableFuture<UUID>();
        start(1, 1000, 10000, jobs, ctx -> newToken.complete(ctx.leaseId()));
        UUID replacement = newToken.get(4, TimeUnit.SECONDS);
        assertThat(replacement).isNotEqualTo(claim.leaseId());
        await().atMost(WAIT).until(() -> row(job).status() == JobStatus.SUCCEEDED);
        assertThat(stopped.isDone()).isFalse();
        var before = row(job);
        release.countDown();
        stopped.get(4, TimeUnit.SECONDS);
        assertThat(row(job)).isEqualTo(before);
        succeeded(job, "lease_expired", "succeeded");
        LoggerFactory.getLogger(getClass()).info("Shutdown recovery job={} old={} deadline={} replacement={} history={}",
                job.id(), claim.leaseId(), lastRenewal.lockedUntil(), replacement, jobs.findAttempts(job.id()));
    }

    @Test
    void maximumRuntimeInterruptsCooperativeHandlerAndReusesWorker() throws Exception {
        var job = submit();
        var entered = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        var threads = ConcurrentHashMap.<Thread>newKeySet();
        start(1, 5000, 500, jobs, ctx -> {
            threads.add(Thread.currentThread());
            assertThat(Thread.currentThread().isInterrupted()).isFalse();
            if (ctx.jobId().equals(job.id()) && ctx.attempt() == 1) {
                entered.countDown();
                try {
                    waitFor(release);
                } catch (InterruptedException ex) {
                    interrupted.countDown();
                    throw ex;
                }
            }
        });
        waitFor(entered);
        var next = submit();
        await().pollInterval(Duration.ofMillis(10)).atMost(WAIT).until(() -> {
            var r = row(job);
            return r.status() == JobStatus.RUNNING && r.updatedAt().isAfter(r.startedAt());
        });
        waitFor(interrupted);
        await().atMost(WAIT).until(() -> row(job).status() == JobStatus.SUCCEEDED && row(next).status() == JobStatus.SUCCEEDED);
        succeeded(job, "failed_retry", "succeeded");
        succeeded(next, "succeeded");
        assertThat(threads).hasSize(1);
    }

    @Test
    void timedOutHandlerStopsRenewingWhilePeerRenewsAndRecoversIt() throws Exception {
        var job = submit();
        var entered = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        var peerRelease = new CountDownLatch(1);
        var replacement = new CompletableFuture<UUID>();
        start(2, 1000, 650, jobs, ctx -> {
            if (!ctx.jobId().equals(job.id())) {
                waitFor(peerRelease);
            } else if (ctx.attempt() == 1) {
                ignoreFirstInterrupt(entered, interrupted);
            } else {
                replacement.complete(ctx.leaseId());
            }
        });
        waitFor(entered);
        waitFor(interrupted);
        var abandoned = row(job);
        var peer = submit();
        try {
            await().pollInterval(Duration.ofMillis(10)).atMost(WAIT).until(() -> {
                var r = row(peer);
                return r.status() == JobStatus.RUNNING && r.updatedAt().isAfter(r.startedAt());
            });
            assertThat(row(job)).isEqualTo(abandoned);
        } finally {
            peerRelease.countDown();
        }
        assertThat(replacement.get(4, TimeUnit.SECONDS)).isNotEqualTo(abandoned.leaseId());
        await().atMost(WAIT).until(() -> row(job).status() == JobStatus.SUCCEEDED);
        var before = row(job);
        release.countDown();
        runtimes.getFirst().stop();
        assertThat(row(job)).isEqualTo(before);
        succeeded(peer, "succeeded");
        succeeded(job, "lease_expired", "succeeded");
        assertThat(jobs.findAttempts(job.id()).getFirst().finishedAt()).isAfterOrEqualTo(abandoned.lockedUntil());
        LoggerFactory.getLogger(getClass()).info("Timeout recovery job={} old={} deadline={} replacement={} history={}",
                job.id(), abandoned.leaseId(), abandoned.lockedUntil(), replacement.get(), jobs.findAttempts(job.id()));
    }

    @Test
    void maxRuntimeStillAppliesWhileDraining() throws Exception {
        var job = submit();
        var entered = new CountDownLatch(1);
        var runtime = start(1, 6000, 400, jobs, ctx -> {
            entered.countDown();
            waitFor(release);
        });
        waitFor(entered);
        stop(runtime).get(3, TimeUnit.SECONDS);
        assertThat(row(job).status()).isEqualTo(JobStatus.READY);
        assertThat(jobs.findAttempts(job.id())).extracting(JobAttempt::outcome).containsExactly("failed_retry");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shutdownRacingAdmittedClaim(boolean force) throws Exception {
        var job = submit();
        var pending = submit();
        var admitted = new CountDownLatch(1);
        var calls = new AtomicInteger();
        var repository = delegate();
        doAnswer(call -> {
            var claim = jobs.claimNext(call.getArgument(0), call.getArgument(1), call.getArgument(2));
            calls.incrementAndGet();
            admitted.countDown();
            waitFor(release); // row locked, transaction still open
            return claim;
        }).when(repository).claimNext(any(), any(), any());
        var handled = new AtomicInteger();
        var runtime = start(1, force ? 120 : 5000, 15000, repository, ctx -> handled.incrementAndGet());
        waitFor(admitted);
        var stopped = stop(runtime);
        if (force) {
            awaitSchedulersStopped();
        }
        release.countDown();
        stopped.get(4, TimeUnit.SECONDS);
        assertThat(calls.get()).isOne();
        assertThat(row(pending)).isEqualTo(pending);
        assertThat(handled.get()).isEqualTo(force ? 0 : 1);
        if (force) {
            assertThat(row(job).status()).isEqualTo(JobStatus.RUNNING);
            assertThat(row(job).leaseId()).isNotNull();
            assertThat(jobs.findAttempts(job.id())).isEmpty();
        } else {
            succeeded(job, "succeeded");
        }
    }

    private void awaitSchedulersStopped() {
        await().atMost(WAIT).until(() -> ownedThreads().stream().noneMatch(t ->
                t.getName().equals("forge-heartbeat") || t.getName().equals("forge-sweeper")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"success", "retry", "uncertain"})
    void shutdownRacingOutcomePersistence(String outcome) throws Exception {
        var job = submit();
        var writing = new CountDownLatch(1);
        var repository = delegate();
        doAnswer(call -> {
            writing.countDown();
            waitFor(release);
            if (outcome.equals("uncertain")) {
                throw new TransientDataAccessResourceException("outcome unavailable");
            }
            return jobs.complete(call.getArgument(0), call.getArgument(1));
        }).when(repository).complete(any(), any());
        doAnswer(call -> {
            writing.countDown();
            waitFor(release);
            return jobs.fail(call.getArgument(0), call.getArgument(1), call.getArgument(2),
                    call.getArgument(3), call.getArgument(4));
        }).when(repository).fail(any(), any(), any(), any(), anyBoolean());
        var runtime = start(1, 100, 150, repository, ctx -> {
            if (outcome.equals("retry")) {
                throw new IllegalArgumentException("retry");
            }
        });
        waitFor(writing);
        var stopped = stop(runtime);
        awaitSchedulersStopped();
        assertThat(stopped.isDone()).isFalse();
        release.countDown();
        stopped.get(3, TimeUnit.SECONDS);
        switch (outcome) {
            case "success" -> succeeded(job, "succeeded");
            case "retry" -> {
                assertThat(row(job).status()).isEqualTo(JobStatus.READY);
                assertThat(jobs.findAttempts(job.id())).extracting(JobAttempt::outcome).containsExactly("failed_retry");
            }
            case "uncertain" -> {
                verify(repository, never()).fail(any(), any(), any(), any(), anyBoolean());
                assertThat(row(job).status()).isEqualTo(JobStatus.RUNNING);
                assertThat(jobs.findAttempts(job.id())).isEmpty();
            }
        }
    }

    @Test
    void overdueCleanupReportsFailureAndDefersCallbackUntilRealTermination() throws Exception {
        submit();
        var entered = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        var runtime = start(1, 100, 15000, jobs, ctx -> ignoreFirstInterrupt(entered, interrupted));
        waitFor(entered);
        var stopped = stop(runtime);
        waitFor(interrupted);
        assertThatThrownBy(runtime::stop).rootCause().hasMessageContaining("Worker cleanup timed out");
        assertThat(stopped.isDone()).isFalse();
        assertThat(runtime.isRunning()).isTrue();
        runtime.start();
        awaitSchedulersStopped();
        release.countDown();
        stopped.get(3, TimeUnit.SECONDS);
        assertThat(runtime.isRunning()).isFalse();
    }
}
