package com.forge.worker;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.forge.config.ForgeProperties;
import com.forge.domain.Job;
import com.forge.store.JobRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@Timeout(10)
class ExecutionInterruptTest {
    private final Duration limit = Duration.ofMillis(80);
    private final JobRepository jobs = mock(JobRepository.class);
    private final HeartbeatManager manager = spy(new HeartbeatManager(jobs, new ForgeProperties(null, null,
            new ForgeProperties.Lease(Duration.ofSeconds(1), Duration.ofMillis(20), limit), null, null)));

    private RunningJob assign(UUID id) {
        var claim = mock(Job.class);
        when(claim.id()).thenReturn(id);
        when(claim.leaseId()).thenReturn(UUID.randomUUID());
        var run = new RunningJob(claim, Thread.currentThread());
        assertThat(manager.register(run)).isTrue();
        return run;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void delayedTimeoutCannotInterruptOutcomeOrReplacement(boolean reuseThread) throws Exception {
        var selected = new CountDownLatch(1);
        var deliver = new CountDownLatch(1);
        try (var heartbeat = Executors.newSingleThreadExecutor()) {
            var a = assign(UUID.randomUUID());
            doAnswer(call -> {
                selected.countDown();
                assertThat(deliver.await(3, TimeUnit.SECONDS)).isTrue();
                return call.callRealMethod();
            }).when(manager).interruptIfCurrent(a, true);
            var tick = heartbeat.submit(() -> manager.heartbeat(a, a.startedNanos + limit.toNanos()));
            try {
                assertThat(selected.await(3, TimeUnit.SECONDS)).isTrue();
                assertThat(manager.beginOutcome(a)).isTrue();
                if (reuseThread) {
                    manager.deregister(a);
                    var b = assign(a.claim.id());
                    assertThat(b.claim.leaseId()).isNotEqualTo(a.claim.leaseId());
                    deliver.countDown();
                    tick.get(3, TimeUnit.SECONDS);
                    assertThat(b.thread.isInterrupted()).isFalse();
                    assertThat(manager.beginOutcome(b)).isTrue();
                    manager.deregister(b);
                } else {
                    deliver.countDown();
                    tick.get(3, TimeUnit.SECONDS);
                    assertThat(a.thread.isInterrupted()).isFalse();
                    manager.deregister(a);
                }
                assertThat(a.timedOut).isFalse();
            } finally {
                deliver.countDown();
            }
        }
    }

    @Test
    void timeoutWinsOnceAtEqualityAndOnlyInterruptsItsExecution() throws Exception {
        when(jobs.heartbeat(any(), any(), any())).thenReturn(true);
        var a = assign(UUID.randomUUID());
        var b = new CompletableFuture<RunningJob>();
        var release = new CountDownLatch(1);
        try (var peer = Executors.newSingleThreadExecutor()) {
            var done = peer.submit(() -> {
                var run = assign(UUID.randomUUID());
                b.complete(run);
                assertThat(release.await(3, TimeUnit.SECONDS)).isTrue();
                assertThat(Thread.currentThread().isInterrupted()).isFalse();
                assertThat(manager.beginOutcome(run)).isTrue();
                manager.deregister(run);
                return true;
            });
            try {
                long atLimit = a.startedNanos + limit.toNanos();
                manager.heartbeat(a, atLimit - 1);
                manager.heartbeat(a, atLimit);
                assertThat(Thread.interrupted()).isTrue();
                manager.heartbeat(a, atLimit + 1);
                assertThat(Thread.currentThread().isInterrupted()).isFalse();
                assertThat(a.timedOut).isTrue();
                assertThat(a.leaseLost()).isFalse();
                var other = b.get(3, TimeUnit.SECONDS);
                manager.heartbeat(other, other.startedNanos + 1);
                UUID aId = a.claim.id();
                UUID aToken = a.claim.leaseId();
                UUID otherId = other.claim.id();
                UUID otherToken = other.claim.leaseId();
                verify(jobs).heartbeat(aId, aToken, Duration.ofSeconds(1));
                verify(jobs).heartbeat(otherId, otherToken, Duration.ofSeconds(1));
                assertThat(manager.beginOutcome(a)).isTrue();
                manager.deregister(a);
            } finally {
                Thread.interrupted();
                release.countDown();
            }
            done.get(3, TimeUnit.SECONDS);
        }
    }

    @Test
    void forcedStopCanWakeHandlerThatIgnoredAnEarlierMaximumRuntimeInterrupt() {
        var run = assign(UUID.randomUUID());
        long atLimit = run.startedNanos + limit.toNanos();
        manager.heartbeat(run, atLimit);
        assertThat(Thread.interrupted()).isTrue();
        manager.forceShutdown();
        assertThat(Thread.interrupted()).isTrue();
        manager.forceShutdown();
        manager.heartbeat(run, atLimit + 1);
        assertThat(Thread.currentThread().isInterrupted()).isFalse();
        assertThat(run.timedOut).isTrue();
        assertThat(manager.beginOutcome(run)).isTrue();
        manager.deregister(run);
    }

    @Test
    void clearsUndeliveredHandlerInterruptBeforeJdbcAndThreadReuse() {
        var a = assign(UUID.randomUUID());
        manager.heartbeat(a, a.startedNanos + limit.toNanos());
        assertThat(a.thread.isInterrupted()).isTrue();
        assertThat(manager.beginOutcome(a)).isTrue();
        assertThat(a.thread.isInterrupted()).isFalse();
        manager.deregister(a);
        var b = assign(a.claim.id());
        assertThat(manager.interruptIfCurrent(a, true)).isFalse();
        assertThat(b.thread.isInterrupted()).isFalse();
        manager.deregister(b);
    }
}
