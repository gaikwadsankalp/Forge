package com.forge.reliability;

import java.time.Duration;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.forge.config.ForgeProperties;
import com.forge.store.JobRepository;
import org.junit.jupiter.api.Test;
import org.springframework.dao.TransientDataAccessResourceException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class LeaseSweeperTest {
    @Test
    void waitsBetweenBatchesSurvivesFailureAndJoinsItsOnlyThread() throws Exception {
        var jobs = mock(JobRepository.class);
        var interval = Duration.ofMillis(40);
        var props = new ForgeProperties(null, null, null, new ForgeProperties.Sweeper(interval, 7), null);
        var sweeper = new LeaseSweeper(jobs, props);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var starts = new CopyOnWriteArrayList<Long>();
        var ends = new CopyOnWriteArrayList<Long>();
        var threads = new CopyOnWriteArrayList<Thread>();
        var active = new AtomicInteger();
        var max = new AtomicInteger();
        when(jobs.sweepExpired(7)).thenAnswer(call -> {
            max.accumulateAndGet(active.incrementAndGet(), Math::max);
            starts.add(System.nanoTime());
            threads.add(Thread.currentThread());
            try {
                if (starts.size() == 1) {
                    entered.countDown();
                    if (!release.await(4, TimeUnit.SECONDS)) {
                        throw new AssertionError("Fixture timed out");
                    }
                    throw new TransientDataAccessResourceException("temporary");
                }
                return starts.size() == 2 ? 0 : 1;
            } finally {
                ends.add(System.nanoTime());
                active.decrementAndGet();
            }
        });
        try {
            sweeper.start();
            sweeper.start();
            assertThat(entered.await(4, TimeUnit.SECONDS)).isTrue();
            await().pollInterval(Duration.ofMillis(10)).during(interval.multipliedBy(2)).atMost(Duration.ofSeconds(3))
                    .until(() -> starts.size() == 1);
            release.countDown();
            await().atMost(Duration.ofSeconds(4)).until(() -> ends.size() >= 3);
        } finally {
            release.countDown();
            sweeper.stop();
        }
        assertThat(max.get()).isOne();
        for (int i = 1; i < starts.size(); i++) {
            assertThat(starts.get(i) - ends.get(i - 1)).isGreaterThanOrEqualTo(interval.toNanos());
        }
        assertThat(threads.stream().distinct().toList()).singleElement().satisfies(thread -> {
            assertThat(thread.getName()).isEqualTo("forge-sweeper");
            assertThat(thread.isAlive()).isFalse();
            assertThat(thread.isVirtual()).isFalse();
        });
        verify(jobs, times(starts.size())).sweepExpired(7);
        verifyNoMoreInteractions(jobs);
    }
}
