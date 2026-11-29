package com.forge.integration;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.forge.store.JobRepository;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;

import static org.assertj.core.api.Assertions.assertThat;

class ReplayApiIT extends AbstractJobHttpIT {
    @Autowired JobRepository jobs;
    private final String queue = "replay-" + UUID.randomUUID();
    private final String request = """
            {"queue":"%s","kind":"poison","payload":{"input":7},"priority":11,"maxAttempts":5,"idempotencyKey":"original"}
            """.formatted(queue);

    @Test
    void distinguishesAllConflictingStatesMissingAndMalformedIds() throws Exception {
        String id = body(post(request)).get("job").get("id").asString();
        checkConflict(id);
        var claim = jobs.claimNext(queue, "worker", Duration.ofMinutes(1)).orElseThrow();
        checkConflict(id);
        assertThat(jobs.complete(claim.id(), claim.leaseId())).isTrue();
        checkConflict(id);
        problem(replay(UUID.randomUUID().toString()), 404);
        problem(replay("malformed"), 400);
        problem(replay("1-1-1-1-1"), 400);
    }

    private void checkConflict(String id) throws Exception {
        var before = body(get(id));
        problem(replay(id), 409);
        assertThat(body(get(id))).isEqualTo(before);
    }

    private void problem(HttpResponse<String> response, int status) {
        assertThat(response.statusCode()).isEqualTo(status);
        assertThat(response.headers().firstValue("Content-Type").orElseThrow()).startsWith("application/problem+json");
        var error = body(response);
        assertThat(error.get("status").asInt()).isEqualTo(status);
        assertThat(error.get("detail").asString()).isNotBlank();
    }

    @RepeatedTest(5)
    void concurrentPostsReplayExactlyOneDeadState() throws Exception {
        String id = body(post(request)).get("job").get("id").asString();
        var first = jobs.claimNext(queue, "worker", Duration.ofMinutes(1)).orElseThrow();
        assertThat(jobs.fail(first.id(), first.leaseId(), "terminal", Duration.ZERO, true)).isTrue();
        var dead = body(get(id));
        var start = new CyclicBarrier(2);
        Callable<HttpResponse<String>> race = () -> {
            start.await(4, TimeUnit.SECONDS);
            return replay(id);
        };
        try (var pool = Executors.newFixedThreadPool(2)) {
            var calls = pool.invokeAll(List.of(race, race), 10, TimeUnit.SECONDS);
            var replies = List.of(calls.getFirst().get(), calls.getLast().get());
            assertThat(replies).extracting(HttpResponse::statusCode).containsExactlyInAnyOrder(200, 409);
            var after = body(get(id));
            var winner = replies.stream().filter(r -> r.statusCode() == 200).findFirst().orElseThrow();
            assertThat(body(winner)).isEqualTo(after);
            assertThat(after.get("attempts")).isEqualTo(dead.get("attempts"));
            var ready = after.get("job");
            for (String field : List.of("id", "queue", "kind", "payload", "priority", "createdAt", "totalAttempts",
                    "maxAttempts", "idempotencyKey", "leaseId", "lockedBy", "lockedUntil")) {
                assertThat(ready.get(field)).as(field).isEqualTo(dead.get("job").get(field));
            }
            assertThat(ready.get("status").asString()).isEqualTo("ready");
            assertThat(ready.get("attempts").asInt()).isZero();
            assertThat(ready.get("totalAttempts").asLong()).isOne();
            for (String field : List.of("lastError", "startedAt", "finishedAt")) {
                assertThat(ready.get(field).isNull()).as(field).isTrue();
            }
            var repeated = post(request);
            assertThat(repeated.statusCode()).isEqualTo(200);
            assertThat(body(repeated).get("created").asBoolean()).isFalse();
            assertThat(body(repeated).get("job")).isEqualTo(ready);
            assertThat(countKey(queue, "original")).isOne();
            LoggerFactory.getLogger(getClass()).info("Replay race job={} HTTP={}/{}", id, replies.getFirst().statusCode(), replies.getLast().statusCode());
        }
    }
}
