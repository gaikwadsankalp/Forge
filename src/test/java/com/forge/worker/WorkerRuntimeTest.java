package com.forge.worker;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import com.forge.config.ForgeProperties;
import com.forge.reliability.BackoffCalculator;
import com.forge.reliability.LeaseSweeper;
import com.forge.store.JobRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.transaction.PlatformTransactionManager;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@Timeout(10)
class WorkerRuntimeTest {
    private final JobRepository jobs = mock(JobRepository.class);
    private WorkerRuntime runtime;

    private WorkerRuntime runtime(boolean enabled, int concurrency, Duration idle) {
        var config = new ForgeProperties(null, new ForgeProperties.Worker(enabled, List.of("test"), concurrency,
                idle, idle, Duration.ofSeconds(20)), new ForgeProperties.Lease(Duration.ofSeconds(30), null,
                Duration.ofMinutes(5)), new ForgeProperties.Sweeper(Duration.ofHours(1), 100), null);
        var random = new Random(1);
        return new WorkerRuntime(jobs, config, mock(PlatformTransactionManager.class), new HandlerRegistry(List.of()),
                new HeartbeatManager(jobs, config), new LeaseSweeper(jobs, config),
                new BackoffCalculator(idle, idle, random), random);
    }

    private List<Thread> threads() {
        return Thread.getAllStackTraces().keySet().stream().filter(t -> t.getName().startsWith("forge-")).toList();
    }

    @AfterEach
    void stop() {
        runtime.stop();
    }

    @Test
    void disabledRuntimeStartsNoThreads() {
        runtime = runtime(false, 4, Duration.ofHours(1));
        runtime.start();
        assertThat(runtime.isRunning()).isFalse();
        assertThat(threads()).isEmpty();
        verifyNoInteractions(jobs);
    }

    @Test
    void repeatedStartAndStopInterruptsIdleWaitsAndJoinsEveryThread() {
        runtime = runtime(true, 3, Duration.ofHours(1));
        for (int start = 1; start <= 2; start++) {
            runtime.start();
            runtime.start();
            await().atMost(Duration.ofSeconds(3)).untilAsserted(() -> {
                var workers = threads().stream().filter(t -> t.getName().contains("-worker-")).toList();
                assertThat(workers).hasSize(3).allMatch(t -> t.getState() == Thread.State.TIMED_WAITING);
            });
            var live = threads();
            assertThat(live).hasSize(5).allMatch(t -> !t.isVirtual());
            verify(jobs, times(3 * start)).claimNext(any(), any(), any());
            runtime.stop();
            runtime.stop();
            assertThat(live).noneMatch(Thread::isAlive);
        }
    }

    @Test
    void concurrentStopsEachCompleteTheirOwnCallback() throws Exception {
        runtime = runtime(true, 2, Duration.ofHours(1));
        runtime.start();
        var workers = threads();
        var ready = new CyclicBarrier(4);
        var callbacks = new AtomicInteger();
        try (var callers = Executors.newFixedThreadPool(4)) {
            var stops = IntStream.range(0, 4).mapToObj(i -> callers.submit(() -> {
                ready.await(3, TimeUnit.SECONDS);
                var complete = new CompletableFuture<Void>();
                runtime.stop(() -> {
                    callbacks.incrementAndGet();
                    complete.complete(null);
                });
                complete.get(3, TimeUnit.SECONDS);
                return true;
            })).toList();
            for (var stopped : stops) {
                assertThat(stopped.get(4, TimeUnit.SECONDS)).isTrue();
            }
        }
        assertThat(callbacks.get()).isEqualTo(4);
        assertThat(workers).noneMatch(Thread::isAlive);
        assertThat(runtime.isRunning()).isFalse();
    }

    @Test
    void transientClaimErrorBacksOffAndRecoversOnSameThreadWhilePeerPolls() {
        var min = Duration.ofMillis(80);
        runtime = runtime(true, 2, min);
        var first = new AtomicLong();
        var retry = new AtomicLong();
        var peerCalls = new AtomicInteger();
        var peer = new CountDownLatch(1);
        Set<Thread> claimers = ConcurrentHashMap.newKeySet();
        when(jobs.claimNext(any(), any(), any())).thenAnswer(call -> {
            var thread = Thread.currentThread();
            claimers.add(thread);
            if (thread.getName().endsWith("-1")) {
                if (first.get() == 0) {
                    assertThat(peer.await(3, TimeUnit.SECONDS)).isTrue();
                    first.set(System.nanoTime());
                    throw new TransientDataAccessResourceException("test disconnect");
                }
                retry.compareAndSet(0, System.nanoTime());
            } else {
                peerCalls.incrementAndGet();
                peer.countDown();
            }
            return Optional.empty();
        });
        runtime.start();
        await().atMost(Duration.ofSeconds(3)).until(() -> retry.get() != 0 && peerCalls.get() >= 2);
        assertThat(Duration.ofNanos(retry.get() - first.get())).isGreaterThanOrEqualTo(min);
        assertThat(claimers).hasSize(2);
    }
}
