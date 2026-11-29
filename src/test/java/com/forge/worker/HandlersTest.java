package com.forge.worker;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.forge.worker.handlers.EchoHandler;
import com.forge.worker.handlers.SleepHandler;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class HandlersTest {
    private final SleepHandler sleep = new SleepHandler(JsonMapper.builder().build());

    private JobContext context(String kind, String payload) {
        return new JobContext(UUID.randomUUID(), kind, payload, 1, UUID.randomUUID(), () -> false);
    }

    @Test
    void handlesEchoAndShortSleep() throws Exception {
        new EchoHandler().handle(context("echo", "{\"message\":\"hello\"}"));
        sleep.handle(context("sleep", "{\"ms\":2}"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"{}", "{\"ms\":-1}", "{\"ms\":0.5}", "{\"ms\":\"1\"}", "{\"ms\":9223372036854775808}"})
    void rejectsInvalidMilliseconds(String payload) {
        assertThatThrownBy(() -> sleep.handle(context("sleep", payload))).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void sleepReturnsCooperativelyAfterObservingLoss() throws Exception {
        var lost = new AtomicBoolean();
        var sleeping = new CountDownLatch(1);
        var ctx = new JobContext(UUID.randomUUID(), "sleep", "{\"ms\":60000}", 1, UUID.randomUUID(), () -> {
            boolean observed = lost.get();
            sleeping.countDown();
            return observed;
        });
        try (var pool = Executors.newSingleThreadExecutor()) {
            var result = pool.submit(() -> {
                sleep.handle(ctx);
                return Thread.currentThread().isInterrupted();
            });
            try {
                assertThat(sleeping.await(2, TimeUnit.SECONDS)).isTrue();
                lost.set(true);
                assertThat(result.get(2, TimeUnit.SECONDS)).isFalse();
            } finally {
                pool.shutdownNow();
            }
        }
    }

    @Test
    void sleepPropagatesInterruption() throws Exception {
        var interrupted = new AtomicBoolean();
        var thread = Thread.ofPlatform().start(() -> {
            try {
                sleep.handle(context("sleep", "{\"ms\":60000}"));
            } catch (InterruptedException ex) {
                interrupted.set(true);
            }
        });
        try {
            await().atMost(Duration.ofSeconds(3)).until(() -> thread.getState() == Thread.State.TIMED_WAITING);
        } finally {
            thread.interrupt();
            assertThat(thread.join(Duration.ofSeconds(3))).isTrue();
        }
        assertThat(interrupted).isTrue();
    }
}
