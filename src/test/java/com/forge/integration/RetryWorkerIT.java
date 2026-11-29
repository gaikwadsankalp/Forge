package com.forge.integration;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.random.RandomGenerator;

import com.forge.domain.Job;
import com.forge.store.JobRepository;
import com.forge.worker.WorkerRuntime;
import com.forge.worker.JobContext;
import com.forge.worker.handlers.FlakyHandler;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import tools.jackson.databind.JsonNode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;

@TestPropertySource(properties = {"forge.worker.enabled=true", "forge.worker.concurrency=1", "forge.worker.queues=t8-worker", "forge.worker.poll-min=10ms",
        "forge.sweeper.interval=1h", "forge.retry.base=268435456ns", "forge.retry.cap=1073741824ns"})
@Import(RetryWorkerIT.Jitter.class)
@DirtiesContext
class RetryWorkerIT extends AbstractJobHttpIT {
    @TestConfiguration(proxyBeanMethods = false)
    static class Jitter {
        @Bean
        @Primary
        RandomGenerator endpointDraw() {
            // Power-of-two bounds: all significant random bits set produces bound minus one nanosecond.
            return new Random(0) {
                @Override
                public void nextBytes(byte[] bytes) {
                    Arrays.fill(bytes, (byte) 0xff);
                }
            };
        }
    }

    @Autowired WorkerRuntime runtime;
    @Autowired JobRepository jobs;
    @MockitoSpyBean FlakyHandler flaky;

    private String submit(String kind, String payload, int max) throws Exception {
        var response = post("""
                {"queue":"t8-worker","kind":"%s","payload":%s,"maxAttempts":%d}
                """.formatted(kind, payload, max));
        assertThat(response.statusCode()).isEqualTo(201);
        return body(response).get("job").get("id").asString();
    }

    private JsonNode state(String id, String status) {
        return await().atMost(Duration.ofSeconds(8)).until(() -> body(get(id)),
                details -> details.get("job").get("status").asString().equals(status));
    }

    // A claim retains its stored run_at. Capture it at handler entry even when retries run quickly.
    private List<Job> observeFlakyClaims() {
        var claims = new CopyOnWriteArrayList<Job>();
        doAnswer(call -> {
            JobContext ctx = call.getArgument(0);
            var row = jobs.findById(ctx.jobId()).orElseThrow();
            assertThat(ctx.attempt()).isEqualTo(row.attempts());
            claims.add(row);
            return call.callRealMethod();
        }).when(flaky).handle(any());
        return claims;
    }

    private void assertSchedule(Job claim, JsonNode failure, long micros) {
        var decision = Instant.parse(failure.get("finishedAt").asString());
        assertThat(claim.runAt()).isEqualTo(decision.plusNanos(micros * 1000));
        assertThat(claim.startedAt()).isAfterOrEqualTo(claim.runAt());
        LoggerFactory.getLogger(getClass()).info("Worker retry job={} previousLifetime={} decision={} runAt={} micros={}",
                claim.id(), failure.get("attemptNo").asLong(), decision, claim.runAt(), micros);
    }

    @Test
    void flakySucceedsOnThirdAttemptAtItsPersistedSchedules() throws Exception {
        var claims = observeFlakyClaims();
        var result = state(submit("flaky", "{\"failures\":2}", 5), "succeeded");
        var history = result.get("attempts");
        assertThat(history.size()).isEqualTo(3);
        assertThat(result.get("job").get("attempts").asInt()).isEqualTo(3);
        assertThat(result.get("job").get("totalAttempts").asLong()).isEqualTo(3);
        assertThat(claims).extracting(Job::attempts).containsExactly(1, 2, 3);
        assertThat(history.get(0).get("outcome").asString()).isEqualTo("failed_retry");
        assertThat(history.get(1).get("outcome").asString()).isEqualTo("failed_retry");
        assertThat(history.get(2).get("outcome").asString()).isEqualTo("succeeded");
        assertSchedule(claims.get(1), history.get(0), 268435);
        assertSchedule(claims.get(2), history.get(1), 536870);
    }

    @Test
    void replayPreservesHistoryAndRestartsFirstAttemptBackoff() throws Exception {
        var claims = observeFlakyClaims();
        var id = submit("flaky", "{\"failures\":2}", 2);
        var dead = state(id, "dead");
        var first = dead.get("attempts");
        assertThat(first.size()).isEqualTo(2);
        assertThat(dead.get("job").get("attempts").asInt()).isEqualTo(2);
        assertThat(dead.get("job").get("totalAttempts").asLong()).isEqualTo(2);
        runtime.stop();
        try {
            var response = replay(id);
            assertThat(response.statusCode()).isEqualTo(200);
            var ready = body(response);
            assertThat(body(get(id))).isEqualTo(ready);
            assertThat(ready.get("attempts")).isEqualTo(first);
            assertThat(ready.get("job").get("id").asString()).isEqualTo(id);
            assertThat(ready.get("job").get("attempts").asInt()).isZero();
            assertThat(ready.get("job").get("totalAttempts").asLong()).isEqualTo(2);
        } finally {
            runtime.start();
        }
        var result = state(id, "dead");
        var history = result.get("attempts");
        assertThat(result.get("job").get("attempts").asInt()).isEqualTo(2);
        assertThat(result.get("job").get("totalAttempts").asLong()).isEqualTo(4);
        assertThat(history.size()).isEqualTo(4);
        assertThat(history.get(0)).isEqualTo(first.get(0));
        assertThat(history.get(1)).isEqualTo(first.get(1));
        assertThat(claims).extracting(Job::attempts).containsExactly(1, 2, 1, 2);
        for (int i = 0; i < 4; i++) {
            assertThat(history.get(i).get("attemptNo").asLong()).isEqualTo(i + 1L);
            assertThat(history.get(i).get("outcome").asString()).isEqualTo(i % 2 == 0 ? "failed_retry" : "failed_dead");
        }
        assertSchedule(claims.get(1), history.get(0), 268435);
        assertSchedule(claims.get(3), history.get(2), 268435);
        LoggerFactory.getLogger(getClass()).info("Two-cycle job={} history={}", id, history);
    }

    @Test
    void poisonCanBeReplayedAgainAfterEachNewDeadTransition() throws Exception {
        var id = submit("poison", "{}", 5);
        for (int lifetime = 1; lifetime <= 3; lifetime++) {
            var dead = state(id, "dead");
            assertThat(dead.get("job").get("attempts").asInt()).isOne();
            assertThat(dead.get("job").get("totalAttempts").asLong()).isEqualTo(lifetime);
            assertThat(dead.get("attempts").size()).isEqualTo(lifetime);
            assertThat(dead.get("attempts").get(lifetime - 1).get("outcome").asString()).isEqualTo("failed_dead");
            if (lifetime < 3) {
                var response = replay(id);
                assertThat(response.statusCode()).isEqualTo(200);
                assertThat(body(response).get("attempts")).isEqualTo(dead.get("attempts"));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"poison", "unregistered"})
    void permanentKindsDieOnFirstAttempt(String kind) throws Exception {
        assertPermanent(state(submit(kind, "{}", 5), "dead"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"{}", "[]", "false", "{\"failures\":-1}", "{\"failures\":1.5}",
            "{\"failures\":\"2\"}", "{\"failures\":2147483648}"})
    void invalidFlakyPayloadIsPermanent(String payload) throws Exception {
        assertPermanent(state(submit("flaky", payload, 5), "dead"));
    }

    private void assertPermanent(JsonNode result) {
        var job = result.get("job");
        assertThat(job.get("attempts").asInt()).isOne();
        assertThat(job.get("totalAttempts").asLong()).isOne();
        assertThat(job.get("maxAttempts").asInt()).isEqualTo(5);
        assertThat(result.get("attempts").size()).isOne();
        assertThat(result.get("attempts").get(0).get("outcome").asString()).isEqualTo("failed_dead");
    }
}
