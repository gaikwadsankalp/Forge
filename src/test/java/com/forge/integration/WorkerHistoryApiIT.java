package com.forge.integration;

import java.time.Duration;
import java.util.UUID;

import com.forge.worker.WorkerRuntime;
import com.forge.worker.JobContext;
import com.forge.worker.JobHandler;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import tools.jackson.databind.JsonNode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@TestPropertySource(properties = {"forge.worker.enabled=true", "forge.worker.concurrency=1", "forge.sweeper.interval=1h", "forge.retry.cap=1ns", "forge.worker.queues=t5-http"})
@Import(WorkerHistoryApiIT.ExpiryFixture.class)
@DirtiesContext
@ExtendWith(OutputCaptureExtension.class)
class WorkerHistoryApiIT extends AbstractJobHttpIT {
    @Autowired WorkerRuntime runtime;

    @TestConfiguration(proxyBeanMethods = false)
    static class ExpiryFixture {
        @Bean
        JobHandler expireDuringExecution(JdbcClient jdbc) {
            return new JobHandler() {
                public String kind() {
                    return "expire-in-test";
                }

                public void handle(JobContext ctx) {
                    jdbc.sql("UPDATE jobs SET locked_until=clock_timestamp() WHERE id=:id")
                            .param("id", ctx.jobId()).update();
                    if (ctx.payloadJson().equals("true")) {
                        throw new IllegalStateException("fixture handler failure");
                    }
                }
            };
        }
    }

    private String submit(String kind, String payload) throws Exception {
        var response = post("""
                {"queue":"t5-http","kind":"%s","payload":%s,"maxAttempts":2}
                """.formatted(kind, payload));
        assertThat(response.statusCode()).isEqualTo(201);
        return body(response).get("job").get("id").asString();
    }

    private JsonNode awaitJob(String id, String state) {
        return await().atMost(Duration.ofSeconds(10)).until(() -> {
            var response = get(id);
            assertThat(response.statusCode()).isEqualTo(200);
            return body(response);
        }, result -> result.get("job").get("status").asString().equals(state));
    }

    @Test
    void servesWorkerGeneratedEchoSleepAndRetryHistory() throws Exception {
        for (String id : new String[]{submit("echo", "{}"), submit("sleep", "{\"ms\":2}")}) {
            var response = awaitJob(id, "succeeded");
            var attempts = response.get("attempts");
            assertThat(attempts.size()).isOne();
            var row = attempts.get(0);
            assertThat(row.get("jobId").asString()).isEqualTo(id);
            assertThat(row.get("attemptNo").asLong()).isOne();
            assertThat(row.get("outcome").asString()).isEqualTo("succeeded");
            assertThat(row.get("error").isNull()).isTrue();
            assertThat(row.get("workerId").asString()).startsWith("forge-");
            assertThat(row.get("startedAt")).isEqualTo(response.get("job").get("startedAt"));
            assertThat(row.get("finishedAt")).isEqualTo(response.get("job").get("finishedAt"));
        }
        var history = awaitJob(submit("sleep", "{\"ms\":-1}"), "dead").get("attempts");
        assertThat(history.size()).isEqualTo(2);
        assertThat(history.get(0).get("attemptNo").asLong()).isOne();
        assertThat(history.get(1).get("attemptNo").asLong()).isEqualTo(2);
        assertThat(history.get(0).get("outcome").asString()).isEqualTo("failed_retry");
        assertThat(history.get(1).get("outcome").asString()).isEqualTo("failed_dead");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void staleHandlerResultIsLoggedAndDiscarded(boolean fail, CapturedOutput output) throws Exception {
        var id = submit("expire-in-test", Boolean.toString(fail));
        awaitJob(submit("echo", "{}"), "succeeded");
        var response = body(get(id));
        var job = response.get("job");
        assertThat(job.get("status").asString()).isEqualTo("running");
        assertThat(response.get("attempts").size()).isZero();
        assertThat(output.getAll()).contains("Lease lost: operation=%s job=%s worker=%s lease=%s".formatted(
                fail ? "fail" : "complete", id, job.get("lockedBy").asString(), job.get("leaseId").asString()));
    }

    @Test
    void completionPersistenceErrorDoesNotTriggerHandlerFailure(CapturedOutput output) throws Exception {
        runtime.stop();
        String id;
        try {
            id = submit("echo", "{}");
            jdbc.sql("INSERT INTO job_attempts(job_id,attempt_no,outcome) VALUES (:id,1,'succeeded')")
                    .param("id", UUID.fromString(id)).update();
        } finally {
            runtime.start();
        }
        awaitJob(submit("echo", "{}"), "succeeded");
        var response = body(get(id));
        assertThat(response.get("job").get("status").asString()).isEqualTo("running");
        assertThat(response.get("attempts").size()).isOne();
        assertThat(response.get("attempts").get(0).get("workerId").isNull()).isTrue();
        assertThat(output.getAll()).contains("repository operation failed (DuplicateKeyException)")
                .doesNotContain("Handler failed for job " + id);
    }
}
