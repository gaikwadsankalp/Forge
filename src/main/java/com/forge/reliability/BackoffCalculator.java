package com.forge.reliability;

import java.math.BigInteger;
import java.time.Duration;
import java.util.Random;
import java.util.random.RandomGenerator;

/** Uniform nanosecond delay in [0, min(cap, base * 2^(attempt - 1))). */
public final class BackoffCalculator {
    private static final BigInteger BILLION = BigInteger.valueOf(1_000_000_000);
    private final BigInteger base;
    private final BigInteger cap;
    private final int cappedExponent;
    private final Random random;

    public BackoffCalculator(Duration base, Duration cap, RandomGenerator random) {
        this.base = positiveNanos(base);
        this.cap = positiveNanos(cap);
        // First exponent for which base * 2^exponent >= cap, even if cap < base.
        this.cappedExponent = this.cap.subtract(BigInteger.ONE).divide(this.base).bitLength();
        this.random = Random.from(random);
    }

    public Duration delay(int attempt) {
        if (attempt < 1) {
            throw new IllegalArgumentException("attempt must be positive");
        }
        int exponent = attempt - 1;
        var bound = exponent >= cappedExponent ? cap : base.shiftLeft(exponent);
        int bits = bound.subtract(BigInteger.ONE).bitLength();
        BigInteger sample;
        do {
            sample = new BigInteger(bits, random);
        } while (sample.compareTo(bound) >= 0);
        var parts = sample.divideAndRemainder(BILLION);
        return Duration.ofSeconds(parts[0].longValueExact(), parts[1].intValueExact());
    }

    private static BigInteger positiveNanos(Duration duration) {
        if (duration == null || !duration.isPositive()) {
            throw new IllegalArgumentException("retry durations must be positive");
        }
        return BigInteger.valueOf(duration.getSeconds()).multiply(BILLION).add(BigInteger.valueOf(duration.getNano()));
    }
}
