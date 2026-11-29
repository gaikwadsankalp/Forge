package com.forge.worker;

import java.time.Duration;
import java.util.Random;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class IdleBackoffTest {
    // Choose either endpoint of each discrete jitter window.
    private IdleBackoff backoff(Duration min, Duration max, boolean largestDelay) {
        return new IdleBackoff(min, max, new Random(0) {
            @Override
            public long nextLong(long bound) {
                return largestDelay ? 0 : bound - 1;
            }
        });
    }

    @Test
    void doublesFromMinimumCapsAndResetsIndependently() {
        var min = Duration.ofNanos(5);
        var max = Duration.ofNanos(17);
        var first = backoff(min, max, true);
        var second = backoff(min, max, true);
        assertThat(first.nextDelay()).isEqualTo(min);
        assertThat(first.nextDelay()).isEqualTo(min.multipliedBy(2));
        assertThat(first.nextDelay()).isEqualTo(max);
        assertThat(first.nextDelay()).isEqualTo(max);
        assertThat(second.nextDelay()).isEqualTo(min);
        first.reset();
        assertThat(first.nextDelay()).isEqualTo(min);
        assertThat(second.nextDelay()).isEqualTo(min.multipliedBy(2));
    }

    @Test
    void jitterCanReachTheBottomOfEachWindowAtNanosecondPrecision() {
        var idle = backoff(Duration.ofNanos(5), Duration.ofNanos(23), false);
        for (int nanos : new int[]{5, 6, 11, 12, 12}) {
            assertThat(idle.nextDelay()).isEqualTo(Duration.ofNanos(nanos));
        }
    }

    @Test
    void equalBoundsStayFixed() {
        var min = Duration.ofNanos(733);
        var idle = backoff(min, min, false);
        assertThat(idle.nextDelay()).isEqualTo(min);
        assertThat(idle.nextDelay()).isEqualTo(min);
    }

    @Test
    void saturationHandlesEntireDurationRange() {
        var max = Duration.ofSeconds(Long.MAX_VALUE, 999_999_999);
        var min = Duration.ofNanos(1);
        var idle = backoff(min, max, true);
        var jittered = backoff(min, max, false);
        for (int i = 0; i < 100; i++) {
            assertThat(jittered.nextDelay()).isBetween(min, idle.nextDelay());
        }
        assertThat(idle.nextDelay()).isEqualTo(max);
        assertThat(jittered.nextDelay()).isBetween(max.dividedBy(2), max);
    }
}
