package com.forge.reliability;

import java.math.BigInteger;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Random;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BackoffCalculatorTest {
    private static final Duration BASE = Duration.ofSeconds(2);
    private static final Duration CAP = Duration.ofMinutes(5);

    // Feed exact unsigned draws to exercise rejection and both endpoints without relying on chance.
    private Random draws(BigInteger... numbers) {
        var remaining = new ArrayDeque<>(Arrays.asList(numbers));
        return new Random(0) {
            @Override
            public void nextBytes(byte[] bytes) {
                var number = remaining.remove().toByteArray();
                int length = Math.min(bytes.length, number.length);
                System.arraycopy(number, number.length - length, bytes, bytes.length - length, length);
            }
        };
    }

    @ParameterizedTest
    @CsvSource({"1,2", "2,4", "3,8", "4,16", "5,32", "6,64", "7,128", "8,256", "9,300", "30,300", "2147483647,300"})
    void defaultBoundsRejectEndpointAndAcceptLastNanosecond(int attempt, int seconds) {
        var upper = Duration.ofSeconds(seconds);
        var endpoint = BigInteger.valueOf(upper.toNanos());
        var calc = new BackoffCalculator(BASE, CAP, draws(endpoint, endpoint.subtract(BigInteger.ONE)));
        assertThat(calc.delay(attempt)).isEqualTo(upper.minusNanos(1));
    }

    @Test
    void acceptsZeroAndCapBelowBaseAndSubmicrosecondPrecision() {
        var calc = new BackoffCalculator(BASE, Duration.ofNanos(123), draws(BigInteger.ZERO, BigInteger.valueOf(122)));
        assertThat(calc.delay(1)).isEqualTo(Duration.ZERO);
        assertThat(calc.delay(Integer.MAX_VALUE)).isEqualTo(Duration.ofNanos(122));
        var tiny = new BackoffCalculator(Duration.ofNanos(1), CAP, new Random(23));
        assertThat(tiny.delay(1)).isEqualTo(Duration.ZERO);
    }

    @Test
    void evenLargestDurationAndAttemptAreRepresentable() {
        var cap = Duration.ofSeconds(Long.MAX_VALUE, 999_999_999);
        var last = BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.TEN.pow(9)).add(BigInteger.valueOf(999_999_998));
        var calc = new BackoffCalculator(Duration.ofNanos(1), cap, draws(last));
        assertThat(calc.delay(Integer.MAX_VALUE)).isEqualTo(cap.minusNanos(1));
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 0, Integer.MIN_VALUE})
    void rejectsNonpositiveAttempt(int attempt) {
        var calculator = new BackoffCalculator(BASE, CAP, new Random(5));
        assertThatThrownBy(() -> calculator.delay(attempt)).isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest
    @CsvSource({"0,10", "-1,10", "10,0", "10,-1"})
    void rejectsNonpositiveDurations(int base, int cap) {
        assertThatThrownBy(() -> new BackoffCalculator(Duration.ofNanos(base), Duration.ofNanos(cap), new Random(0)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void seededDelaysAreReproducibleAndWithinBounds() {
        var a = new BackoffCalculator(BASE, CAP, new Random(9186));
        var b = new BackoffCalculator(BASE, CAP, new Random(9186));
        for (int i = 0; i < 500; i++) {
            int attempt = i % 10 + 1;
            var upper = Duration.ofSeconds(Math.min(300, 2L << (attempt - 1)));
            assertThat(a.delay(attempt)).isEqualTo(b.delay(attempt)).isGreaterThanOrEqualTo(Duration.ZERO).isLessThan(upper);
        }
    }
}
