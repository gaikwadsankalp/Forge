package com.forge.integration;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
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
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.AdditionalAnswers;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

@TestPropertySource(properties = {"spring.flyway.schemas=t9_workers", "spring.datasource.hikari.schema=t9_workers",
        "forge.worker.concurrency=4", "forge.worker.poll-min=5ms", "forge.worker.poll-max=40ms",
        "forge.lease.duration=3s", "forge.lease.heartbeat-interval=200ms", "forge.sweeper.interval=200ms",
        "forge.retry.cap=5ms"})
@ExtendWith(OutputCaptureExtension.class)
class ConcurrentWorkerIT extends AbstractJobHttpIT {
    private static final Duration TIMEOUT = Duration.ofSeconds(15);
    @Autowired ForgeProperties properties;
    @Autowired JobRepository jobs;
    @Autowired PlatformTransactionManager transactions;
    @Autowired List<JobHandler> builtIns;
    @Autowired BackoffCalculator backoff;
    @Autowired RandomGenerator random;
    private WorkerRuntime runtime;

    // Each test owns its queue, its recorder and both schedulers.
    private final String queue = "t9-" + UUID.randomUUID();
    private final Map<UUID, Integer> invocations = new ConcurrentHashMap<>();
    private final Map<UUID, JobContext> contexts = new ConcurrentHashMap<>();
    private final Set<Thread> executionThreads = ConcurrentHashMap.newKeySet();
    private final Set<UUID> boundResources = ConcurrentHashMap.newKeySet();
    private final CountDownLatch release = new CountDownLatch(1);

    private JobHandler gated(String kind, JobHandler delegate) {
        return new JobHandler() {
            public String kind() {
                return kind;
            }

            public void handle(JobContext ctx) throws Exception {
                invocations.merge(ctx.jobId(), 1, Integer::sum);
                executionThreads.add(Thread.currentThread());
                if (TransactionSynchronizationManager.isActualTransactionActive()
                        || !TransactionSynchronizationManager.getResourceMap().isEmpty()) {
                    boundResources.add(ctx.jobId());
                }
                contexts.put(ctx.jobId(), ctx);
                if (!release.await(20, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Timed out waiting for handler release");
                }
                if (delegate != null) {
                    delegate.handle(ctx);
                }
            }
        };
    }

    private void start(List<String> queues, int concurrency, List<JobHandler> handlers) {
        start(queues, concurrency, handlers, jobs);
    }

    private void start(List<String> queues, int concurrency, List<JobHandler> handlers, JobRepository repository) {
        var worker = properties.worker();
        var config = new ForgeProperties(properties.api(), new ForgeProperties.Worker(true, queues, concurrency,
                worker.pollMin(), worker.pollMax(), worker.drainTimeout()), properties.lease(),
                properties.sweeper(), properties.retry());
        runtime = new WorkerRuntime(repository, config, transactions, new HandlerRegistry(handlers),
                new HeartbeatManager(repository, config), new LeaseSweeper(repository, config), backoff, random);
        runtime.start();
    }

    private List<Thread> runtimeThreads() {
        return Thread.getAllStackTraces().keySet().stream().filter(t -> t.getName().startsWith("forge-")).toList();
    }

    private void awaitFourHandlers() {
        await().atMost(TIMEOUT).until(() -> contexts.size() == 4);
        assertThat(executionThreads).hasSize(4).allMatch(t -> !t.isVirtual());
        var threads = runtimeThreads();
        assertThat(threads).hasSize(6).containsAll(executionThreads);
        assertThat(threads).filteredOn(t -> t.getName().equals("forge-heartbeat")).hasSize(1);
        assertThat(threads).filteredOn(t -> t.getName().equals("forge-sweeper")).hasSize(1);
    }

    @AfterEach
    void stop() {
        release.countDown();
        if (runtime != null) {
            var threads = runtimeThreads();
            runtime.stop();
            assertThat(threads).noneMatch(Thread::isAlive);
            assertThat(runtimeThreads()).isEmpty();
        }
    }

    private Job insert(String queue, String kind, String payload) {
        return jobs.insert(new EnqueueCommand(queue, kind, payload, 0, null, 3, null));
    }

    private List<UUID> seed(String queue, String kind, int count) {
        return jdbc.sql("""
                INSERT INTO jobs (queue,kind) SELECT :queue,:kind FROM generate_series(1,:count) RETURNING id
                """).param("queue", queue).param("kind", kind).param("count", count).query(UUID.class).list();
    }

    private int count(String sql) {
        return jdbc.sql(sql).param("queue", queue).query(Integer.class).single();
    }

    @Test
    void processesFiveThousandJobs(CapturedOutput output) {
        var ids = seed(queue, "record", 5000);
        assertThat(ids).hasSize(5000).doesNotHaveDuplicates();
        start(List.of(queue), properties.worker().concurrency(), List.of(gated("record", null)));
        awaitFourHandlers();
        assertThat(count("SELECT count(*) FROM jobs WHERE queue=:queue AND status='running'")).isEqualTo(4);
        release.countDown();
        await().atMost(Duration.ofSeconds(120)).until(() ->
                count("SELECT count(*) FROM jobs WHERE queue=:queue AND status='succeeded'") == 5000);

        assertThat(count("SELECT count(*) FROM jobs WHERE queue=:queue")).isEqualTo(5000);
        int valid = count("""
                SELECT count(*) FROM jobs WHERE queue=:queue AND status='succeeded' AND attempts=1 AND total_attempts=1
                  AND lease_id IS NULL AND locked_by IS NULL AND locked_until IS NULL AND finished_at IS NOT NULL
                """);
        assertThat(valid).isEqualTo(5000);
        String histories = " FROM job_attempts a JOIN jobs j ON a.job_id=j.id WHERE j.queue=:queue";
        assertThat(count("SELECT count(*)" + histories)).isEqualTo(5000);
        int successes = count("SELECT count(DISTINCT j.id)" + histories + " AND a.attempt_no=1 AND a.outcome='succeeded'");
        assertThat(successes).isEqualTo(5000);
        assertThat(invocations.keySet()).containsExactlyInAnyOrderElementsOf(ids);
        assertThat(invocations.values()).containsOnly(1);
        int calls = invocations.values().stream().mapToInt(Integer::intValue).sum();
        assertThat(calls).isEqualTo(5000);
        assertThat(executionThreads).hasSize(4);
        assertThat(boundResources).isEmpty();
        assertThat(output.getAll()).doesNotContain("repository operation failed", "Handler failed for job",
                "Lease lost:", "Heartbeat failed", "Expired-job sweep failed");
        LoggerFactory.getLogger(getClass()).info(
                "Bulk jobs={} validSucceeded={} histories={} invocations={} distinct={} threads={}",
                ids.size(), valid, successes, calls, invocations.size(),
                executionThreads.stream().map(Thread::getName).sorted().toList());
    }

    @Test
    void fourBlockedHandlersRetainTheirLeasesAndLeaveDatabaseConnectionsAvailable() throws Exception {
        var ids = seed(queue, "hold", 4);
        start(List.of(queue), 4, List.of(gated("hold", null)));
        awaitFourHandlers();
        assertThat(boundResources).isEmpty();
        assertThat(contexts.values()).extracting(JobContext::leaseId).doesNotHaveDuplicates();

        // A different database session sees and locks all four committed rows in a single statement.
        await().atMost(TIMEOUT).ignoreException(CannotAcquireLockException.class).untilAsserted(() ->
                assertThat(jdbc.sql("SELECT id FROM jobs WHERE queue=:queue AND status='running' FOR UPDATE NOWAIT")
                        .param("queue", queue).query(UUID.class).list()).containsExactlyInAnyOrderElementsOf(ids));
        var response = get(ids.getFirst().toString());
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(body(response).get("job").get("status").asString()).isEqualTo("running");

        var abandoned = insert(queue + "-other", "hold", "{}");
        jobs.claimNext(abandoned.queue(), "absent", Duration.ofMillis(100)).orElseThrow();
        await().atMost(TIMEOUT).until(() -> jobs.findById(abandoned.id()).orElseThrow().status() == JobStatus.READY);
        assertThat(jobs.findAttempts(abandoned.id())).extracting(JobAttempt::outcome).containsExactly("lease_expired");

        await().atMost(TIMEOUT).untilAsserted(() -> {
            for (var id : ids) {
                var row = jobs.findById(id).orElseThrow();
                assertThat(row.leaseId()).isEqualTo(contexts.get(id).leaseId());
                assertThat(row.updatedAt()).isAfter(row.startedAt().plus(properties.lease().duration()));
                assertThat(row.lockedUntil()).isEqualTo(row.updatedAt().plus(properties.lease().duration()));
                assertThat(contexts.get(id).leaseLost().get()).isFalse();
            }
        });
        release.countDown();
        for (var id : ids) {
            awaitHistory(id, JobStatus.SUCCEEDED, "succeeded");
        }
    }

    @Test
    void oneLostLeaseLeavesThreeLiveExecutionsUnaffected() {
        var ids = seed(queue, "hold", 4);
        start(List.of(queue), 4, List.of(gated("hold", null)));
        awaitFourHandlers();
        var lost = contexts.get(ids.getFirst());
        UUID replacement = UUID.randomUUID();
        assertThat(jdbc.sql("""
                UPDATE jobs SET lease_id=:replacement, locked_until=clock_timestamp() + interval '1 hour'
                WHERE id=:id AND lease_id=:old
                """).param("id", lost.jobId()).param("replacement", replacement).param("old", lost.leaseId())
                .update()).isOne();
        await().atMost(TIMEOUT).until(() -> lost.leaseLost().get());
        release.countDown();
        for (var id : ids.subList(1, ids.size())) {
            awaitHistory(id, JobStatus.SUCCEEDED, "succeeded");
            assertThat(contexts.get(id).leaseLost().get()).isFalse();
        }
        runtime.stop();
        assertThat(jobs.findById(lost.jobId()).orElseThrow().leaseId()).isEqualTo(replacement);
        assertThat(jobs.findAttempts(lost.jobId())).isEmpty();
    }

    @Test
    void failedClaimRecoversAndRunsAlongsideThreeHealthyClaimers() {
        var ids = seed(queue, "hold", 4);
        var failed = new AtomicLong();
        var retried = new AtomicLong();
        var repository = mock(JobRepository.class, AdditionalAnswers.delegatesTo(jobs));
        doAnswer(call -> {
            String worker = call.getArgument(1);
            if (worker.endsWith("-worker-1")) {
                if (failed.compareAndSet(0, System.nanoTime())) {
                    throw new TransientDataAccessResourceException("injected claim failure");
                }
                retried.compareAndSet(0, System.nanoTime());
            }
            return jobs.claimNext(call.getArgument(0), worker, call.getArgument(2));
        }).when(repository).claimNext(any(), any(), any());
        start(List.of(queue), 4, List.of(gated("hold", null)), repository);
        awaitFourHandlers();
        assertThat(failed.get()).isNotZero();
        assertThat(Duration.ofNanos(retried.get() - failed.get())).isGreaterThanOrEqualTo(properties.worker().pollMin());
        assertThat(executionThreads).extracting(Thread::getName).anyMatch(name -> name.endsWith("-worker-1"));
        release.countDown();
        for (var id : ids) {
            awaitHistory(id, JobStatus.SUCCEEDED, "succeeded");
        }
    }

    @Test
    void isolatesSuccessRetryPermanentAndUnknownOutcomes() {
        var handlers = builtIns.stream().map(handler -> gated(handler.kind(), handler)).toList();
        var echo = insert(queue, "echo", "{}");
        var flaky = insert(queue, "flaky", "{\"failures\":1}");
        var poison = insert(queue, "poison", "{}");
        var sleep = insert(queue, "sleep", "{\"ms\":0}");
        start(List.of(queue), 4, handlers);
        awaitFourHandlers();
        var unknown = insert(queue, "missing", "{}");
        release.countDown();
        awaitHistory(echo.id(), JobStatus.SUCCEEDED, "succeeded");
        awaitHistory(sleep.id(), JobStatus.SUCCEEDED, "succeeded");
        awaitHistory(flaky.id(), JobStatus.SUCCEEDED, "failed_retry", "succeeded");
        awaitHistory(poison.id(), JobStatus.DEAD, "failed_dead");
        awaitHistory(unknown.id(), JobStatus.DEAD, "failed_dead");
        assertThat(jobs.findAttempts(flaky.id()).getFirst().error()).isEqualTo("flaky failure on cycle attempt 1");
        assertThat(jobs.findById(poison.id()).orElseThrow().lastError()).isEqualTo("poison job failed permanently");
        assertThat(jobs.findById(unknown.id()).orElseThrow().lastError()).isEqualTo("Unknown handler kind");
        assertThat(contexts.values()).allMatch(ctx -> !ctx.leaseLost().get());
    }

    private void awaitHistory(UUID id, JobStatus status, String... outcomes) {
        await().atMost(TIMEOUT).untilAsserted(() -> {
            var row = jobs.findById(id).orElseThrow();
            assertThat(row.status()).isEqualTo(status);
            assertThat(row.attempts()).isEqualTo(outcomes.length);
            assertThat(row.totalAttempts()).isEqualTo(outcomes.length);
            assertThat(jobs.findAttempts(id)).extracting(JobAttempt::outcome).containsExactly(outcomes);
        });
    }

    @Test
    void visitsSecondQueueWhileFirstHasBacklogAndSkipsUnconfiguredQueue() {
        seed(queue, "echo", 30);
        var second = insert(queue + "-second", "hold", "{}");
        var outside = insert(queue + "-outside", "hold", "{}");
        var handlers = new ArrayList<>(builtIns);
        handlers.add(gated("hold", null));
        start(List.of(queue, second.queue()), 1, handlers);
        await().atMost(TIMEOUT).until(() -> contexts.containsKey(second.id()));
        assertThat(count("SELECT count(*) FROM jobs WHERE queue=:queue AND status='ready'")).isEqualTo(29);
        assertThat(jobs.findById(outside.id()).orElseThrow()).isEqualTo(outside);
        release.countDown();
        awaitHistory(second.id(), JobStatus.SUCCEEDED, "succeeded");
        await().atMost(TIMEOUT).until(() ->
                count("SELECT count(*) FROM jobs WHERE queue=:queue AND status='succeeded'") == 30);
        assertThat(jobs.findById(outside.id()).orElseThrow()).isEqualTo(outside);
    }
}
