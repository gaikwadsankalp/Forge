package com.forge.worker;

import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.random.RandomGenerator;

/** Owned by a single claim loop. Only the next idle wait changes. */
final class IdleBackoff {
    private final Duration minimum;
    private final Duration maximum;
    private final RandomGenerator random;
    private Duration upper;

    IdleBackoff(Duration minimum, Duration maximum, RandomGenerator random) {
        this.minimum = minimum;
        this.maximum = maximum;
        this.random = random;
        reset();
    }

    void reset() {
        upper = minimum;
    }

    Duration nextDelay() {
        Duration current = upper;
        Duration headroom = maximum.minus(current);
        upper = current.plus(current.compareTo(headroom) <= 0 ? current : headroom);

        Duration lower = current.dividedBy(2);
        if (lower.compareTo(minimum) < 0) {
            lower = minimum;
        }
        // Conversion saturates for jitter windows wider than Long.MAX_VALUE nanoseconds.
        long width = TimeUnit.NANOSECONDS.convert(current.minus(lower));
        return width == 0 ? current : current.minusNanos(random.nextLong(width));
    }
}
