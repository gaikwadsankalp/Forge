package com.forge.worker;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.forge.config.ForgeProperties;
import com.forge.domain.Job;
import com.forge.store.JobRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.TransientDataAccessResourceException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class HeartbeatManagerTest {
    private static final Duration LEASE = Duration.ofSeconds(2);
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private final JobRepository jobs = mock(JobRepository.class);
    private final ForgeProperties config = new ForgeProperties(null, null,
            new ForgeProperties.Lease(LEASE, Duration.ofMillis(15), Duration.ofMinutes(5)), null, null);
    private final HeartbeatManager manager = new HeartbeatManager(jobs, config);

    private RunningJob execution(UUID id) {
        var claim = mock(Job.class);
        when(claim.id()).thenReturn(id);
        when(claim.leaseId()).thenReturn(UUID.randomUUID());
        when(claim.lockedBy()).thenReturn("test-worker");
        return new RunningJob(claim, Thread.ofPlatform().unstarted(() -> {}));
    }

    @AfterEach
    void stop() {
        manager.stop();
    }

    @Test
    void emptyRegistryMakesNoCalls() {
        manager.start();
        await().during(Duration.ofMillis(100)).atMost(TIMEOUT).untilAsserted(() -> verifyNoInteractions(jobs));
    }

    @Test
    void onePlatformThreadRenewsActiveExecutionsRetriesErrorsAndStopsRenewingLostClaims() {
        var lost = execution(UUID.randomUUID());
        var retry = execution(UUID.randomUUID());
        var healthy = execution(UUID.randomUUID());
        var threads = ConcurrentHashMap.<Thread>newKeySet();
        var retries = new AtomicInteger();
        var successes = new AtomicInteger();
        when(jobs.heartbeat(any(), any(), any())).thenAnswer(call -> {
            threads.add(Thread.currentThread());
            UUID lease = call.getArgument(1);
            if (lease.equals(retry.claim.leaseId()) && retries.incrementAndGet() == 1) {
                throw new TransientDataAccessResourceException("temporary");
            }
            if (lease.equals(healthy.claim.leaseId())) {
                successes.incrementAndGet();
            }
            return !lease.equals(lost.claim.leaseId());
        });
        manager.register(lost);
        manager.register(retry);
        manager.register(healthy);
        manager.start();
        manager.start();
        await().atMost(TIMEOUT).until(() -> retries.get() >= 3 && successes.get() >= 3 && lost.leaseLost());
        assertThat(retry.leaseLost()).isFalse();
        assertThat(healthy.leaseLost()).isFalse();
        verify(jobs, times(1)).heartbeat(lost.claim.id(), lost.claim.leaseId(), LEASE);
        manager.stop();
        assertThat(threads).singleElement().satisfies(thread -> {
            assertThat(thread.isVirtual()).isFalse();
            assertThat(thread.isAlive()).isFalse();
        });
    }

    @Test
    void delayedRejectionAfterDeregistrationCannotAffectReplacement() throws Exception {
        var id = UUID.randomUUID();
        var old = execution(id);
        var next = execution(id);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var renewed = new AtomicInteger();
        when(jobs.heartbeat(id, old.claim.leaseId(), LEASE)).thenAnswer(call -> {
            entered.countDown();
            assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
            return false;
        });
        when(jobs.heartbeat(id, next.claim.leaseId(), LEASE)).thenAnswer(call -> {
            renewed.incrementAndGet();
            return true;
        });
        manager.register(old);
        manager.start();
        try {
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            manager.register(next);
            manager.deregister(old);
        } finally {
            release.countDown();
        }
        await().atMost(TIMEOUT).until(() -> renewed.get() >= 3);
        assertThat(old.leaseLost()).isFalse();
        assertThat(next.leaseLost()).isFalse();
        verify(jobs, times(1)).heartbeat(id, old.claim.leaseId(), LEASE);
    }

    @Test
    void delayedRejectionDuringOutcomeDoesNotReportLeaseLoss() throws Exception {
        var execution = execution(UUID.randomUUID());
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        when(jobs.heartbeat(any(), any(), any())).thenAnswer(call -> {
            entered.countDown();
            assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
            return false;
        });
        manager.register(execution);
        manager.start();
        try {
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(manager.beginOutcome(execution)).isTrue();
        } finally {
            release.countDown();
        }
        // A later tick on the same thread proves the in-flight response was processed.
        var next = execution(UUID.randomUUID());
        manager.register(next);
        await().atMost(TIMEOUT).until(next::leaseLost);
        assertThat(execution.leaseLost()).isFalse();
        verify(jobs, times(1)).heartbeat(execution.claim.id(), execution.claim.leaseId(), LEASE);
    }
}
