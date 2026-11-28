package com.forge.worker;

import java.time.Duration;
import java.util.UUID;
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
