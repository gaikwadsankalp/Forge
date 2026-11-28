package com.forge.config;

import java.time.Duration;
import java.util.List;

import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties("forge")
public record ForgeProperties(
        @NotNull @Valid Api api,
        @NotNull @Valid Worker worker,
        @NotNull @Valid Lease lease,
        @NotNull @Valid Sweeper sweeper,
        @NotNull @Valid Retry retry) {

    public record Api(boolean enabled) {}

    public record Worker(boolean enabled, @NotEmpty List<@NotBlank String> queues,
                         @Positive @Max(Integer.MAX_VALUE - 4) int concurrency,
                         Duration pollMin, Duration pollMax, Duration drainTimeout) {
        public Worker {
            if (queues != null) {
                queues = List.copyOf(queues);
            }
        }

        @AssertTrue(message = "poll durations must be positive and ordered, and drain timeout positive")
        public boolean isTimingValid() {
            return positive(pollMin) && positive(pollMax) && pollMin.compareTo(pollMax) <= 0
                    && positive(drainTimeout);
        }
    }

    public record Lease(Duration duration, Duration heartbeatInterval, Duration maxRuntime) {
        public Lease {
            if (heartbeatInterval == null && duration != null) {
                heartbeatInterval = duration.dividedBy(3);
            }
        }

        @AssertTrue(message = "heartbeat must be positive and shorter than the lease, and max runtime positive")
        public boolean isTimingValid() {
            return positive(duration) && positive(heartbeatInterval)
                    && heartbeatInterval.compareTo(duration) < 0 && positive(maxRuntime);
        }
    }

    public record Sweeper(Duration interval, @Positive int batch) {
        @AssertTrue(message = "sweeper interval must be positive")
        public boolean isIntervalValid() {
            return positive(interval);
        }
    }

    public record Retry(Duration base, Duration cap, @Positive int defaultMaxAttempts) {
        @AssertTrue(message = "retry durations must be positive and base must not exceed cap")
        public boolean isTimingValid() {
            return positive(base) && positive(cap) && base.compareTo(cap) <= 0;
        }
    }

    private static boolean positive(Duration value) {
        return value != null && value.isPositive();
    }
}
