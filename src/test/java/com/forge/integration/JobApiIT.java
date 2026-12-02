package com.forge.integration;

import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

class JobApiIT extends AbstractJobHttpIT {
    @Test
    void listsFilteredPagesAcrossTimestampTies() throws Exception {
        String queue = "page-" + UUID.randomUUID();
        jdbc.sql("""
                INSERT INTO jobs(queue, kind, status)
                VALUES (:queue, 'a', 'ready'), (:queue, 'b', 'ready'), (:queue, 'c', 'dead'),
                       (:other, 'd', 'ready')
                """).param("queue", queue).param("other", queue + "-other").update();
        var ids = jdbc.sql("SELECT id::text FROM jobs WHERE queue=:queue AND status='ready' ORDER BY id DESC")
                .param("queue", queue).query(String.class).list();
        String path = "/v1/jobs?limit=1&status=ready&queue=" + queue;
        var first = body(getPath(path));
        assertThat(first.get("jobs").size()).isOne();
        assertThat(first.at("/jobs/0/id").asString()).isEqualTo(ids.getFirst());
        var second = body(getPath(path + "&cursor=" + first.get("nextCursor").asString()));
        assertThat(second.get("jobs").size()).isOne();
        assertThat(second.at("/jobs/0/id").asString()).isEqualTo(ids.getLast());
        assertThat(second.get("nextCursor").isNull()).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {"cursor=broken", "cursor=now~123", "status=invalid", "limit=201", "limit=0"})
    void rejectsInvalidListParameters(String query) throws Exception {
        assertThat(getPath("/v1/jobs?" + query).statusCode()).isEqualTo(400);
    }

    @Test
    void minimalEnqueueAndGetUseDatabaseAndConfigurationDefaults() throws Exception {
        var response = post("{\"kind\":\"unregistered\"}");
        assertThat(response.statusCode()).isEqualTo(201);
        var result = body(response);
        assertThat(result.get("created").asBoolean()).isTrue();
        var job = result.get("job");
        var id = job.get("id").asString();
        assertThat(UUID.fromString(id)).isNotNull();
        assertThat(response.headers().firstValue("Location")).contains("/v1/jobs/" + id);
        assertThat(job.get("status").asString()).isEqualTo("ready");
        assertThat(job.get("queue").asString()).isEqualTo("default");
        assertThat(job.get("payload")).isEqualTo(json.readTree("{}"));
        assertThat(job.get("priority").asInt()).isZero();
        assertThat(job.get("maxAttempts").asInt()).isEqualTo(9);
        assertThat(job.get("attempts").asInt()).isZero();
        assertThat(job.get("totalAttempts").asLong()).isZero();
        for (String field : new String[]{"leaseId", "lockedBy", "lockedUntil", "startedAt", "finishedAt", "idempotencyKey", "lastError"}) {
            assertThat(job.get(field).isNull()).as(field).isTrue();
        }
        assertThat(job.get("runAt")).isEqualTo(job.get("createdAt")).isEqualTo(job.get("updatedAt"));
        var lookup = get(id);
        assertThat(lookup.statusCode()).isEqualTo(200);
        assertThat(body(lookup).get("job")).isEqualTo(job);
        assertThat(body(lookup).get("attempts")).isEqualTo(json.readTree("[]"));
        var another = post("""
                {"kind":"unregistered","priority":null,"payload":null,"runAt":null,"maxAttempts":null,
                 "idempotencyKey":null,"queue":null}
                """);
        assertThat(another.statusCode()).isEqualTo(201);
        assertThat(body(another).get("job").get("id").asString()).isNotEqualTo(id);
    }

    @Test
    void duplicatesReturnOriginalRegardlessOfNewValues() throws Exception {
        String key = UUID.randomUUID().toString();
        String first = """
                {"queue":"bulk","kind":"first","priority":-2147483648,"maxAttempts":2,
                 "payload":[42,{"price":0.12345678901234567891}],"runAt":"2000-01-01T07:00:00+07:00","idempotencyKey":"%s"}
                """.formatted(key);
        var created = post(first);
        assertThat(created.statusCode()).isEqualTo(201);
        var original = body(created).get("job");
        assertThat(original.get("priority").asInt()).isEqualTo(Integer.MIN_VALUE);
        assertThat(original.get("maxAttempts").asInt()).isEqualTo(2);
        assertThat(original.get("payload")).isEqualTo(json.readTree(first).get("payload"));
        assertThat(Instant.parse(original.get("runAt").asString())).isEqualTo(Instant.parse("2000-01-01T00:00:00Z"));
        String changed = """
                {"queue":"bulk","kind":"other","payload":{"new":true},"runAt":"2030-01-01T00:00:00Z",
                 "priority":2147483647,"idempotencyKey":"%s"}
                """.formatted(key);
        var duplicate = post(changed);
        assertThat(duplicate.statusCode()).isEqualTo(200);
        assertThat(body(duplicate).get("created").asBoolean()).isFalse();
        assertThat(body(duplicate).get("job")).isEqualTo(original);
        assertThat(body(get(original.get("id").asString())).get("job")).isEqualTo(original);
        assertThat(countKey("bulk", key)).isOne();
        var otherQueue = post(changed.replace("\"bulk\"", "\"mail\""));
        assertThat(otherQueue.statusCode()).isEqualTo(201);
        assertThat(body(otherQueue).get("job").get("id")).isNotEqualTo(original.get("id"));
        assertThat(body(otherQueue).get("job").get("priority").asInt()).isEqualTo(Integer.MAX_VALUE);
    }

    @Test
    void getsAllLifetimeAttemptsInOrderForOnlyThisJob() throws Exception {
        var id = UUID.fromString(body(post("{\"kind\":\"history\"}")).get("job").get("id").asString());
        var other = UUID.fromString(body(post("{\"kind\":\"other\"}")).get("job").get("id").asString());
        jdbc.sql("""
                INSERT INTO job_attempts(job_id,attempt_no,outcome,worker_id,started_at,error)
                VALUES (:id,3000000000,'succeeded','w2',now(),NULL),
                       (:other,99,'succeeded',NULL,NULL,NULL), (:id,1,'failed_retry',NULL,NULL,'temporary')
                """).param("id", id).param("other", other).update();
        var response = get(id.toString());
        assertThat(response.statusCode()).isEqualTo(200);
        var history = body(response).get("attempts");
        assertThat(history.size()).isEqualTo(2);
        var first = history.get(0);
        assertThat(first.get("jobId").asString()).isEqualTo(id.toString());
        assertThat(first.get("attemptNo").asLong()).isOne();
        assertThat(first.get("outcome").asString()).isEqualTo("failed_retry");
        assertThat(first.get("workerId").isNull()).isTrue();
        assertThat(first.get("startedAt").isNull()).isTrue();
        assertThat(first.get("error").asString()).isEqualTo("temporary");
        var last = history.get(1);
        assertThat(last.get("attemptNo").asLong()).isEqualTo(3_000_000_000L);
        assertThat(last.get("workerId").asString()).isEqualTo("w2");
        assertThat(Instant.parse(last.get("startedAt").asString())).isEqualTo(Instant.parse(last.get("finishedAt").asString()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"{}", "{\"kind\":\"  \"}", "{\"kind\":null}", "{\"kind\":\"x\",\"queue\":\"  \"}",
            "{\"kind\":\"x\",\"idempotencyKey\":\"\"}", "{\"kind\":\"x\",\"maxAttempts\":0}", "broken-json",
            "{\"kind\":42}", "{\"kind\":true}", "{\"kind\":\"x\",\"priority\":1.9}",
            "{\"kind\":\"x\",\"maxAttempts\":\"3\"}", "{\"kind\":\"x\",\"priority\":2147483648}",
            "{\"kind\":\"x\",\"runAt\":17}", "{\"kind\":\"x\",\"runAt\":\"bad\"}",
            "{\"kind\":\"x\",\"runAt\":\"2030-01-01T00:00:00\"}", "{\"kind\":\"x\"} {}"})
    void invalidRequestReturnsProblemAndCreatesNoRows(String invalid) throws Exception {
        var count = jdbc.sql("SELECT count(*) FROM jobs");
        long before = count.query(Long.class).single();
        assertProblem(post(invalid), 400);
        assertThat(count.query(Long.class).single()).isEqualTo(before);
    }

    @Test
    void distinguishesMissingJobFromMalformedId() throws Exception {
        assertProblem(get(UUID.randomUUID().toString()), 404);
        assertProblem(get("not-a-uuid"), 400);
        assertProblem(get("1-1-1-1-1"), 400);
    }

    private void assertProblem(HttpResponse<String> response, int status) {
        assertThat(response.statusCode()).as(response.body()).isEqualTo(status);
        assertThat(response.headers().firstValue("Content-Type").orElseThrow()).startsWith("application/problem+json");
        var problem = body(response);
        assertThat(problem.get("status").asInt()).isEqualTo(status);
        assertThat(problem.get("title").asString()).isNotBlank();
        assertThat(problem.get("detail").asString()).isNotBlank();
        assertThat(response.body()).doesNotContain("SQLException", "Exception:", "org.springframework.", "stackTrace");
    }
}
