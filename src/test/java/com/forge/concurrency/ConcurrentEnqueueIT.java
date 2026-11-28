package com.forge.concurrency;

import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.forge.integration.AbstractJobHttpIT;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.TestReporter;

import static org.assertj.core.api.Assertions.assertThat;

class ConcurrentEnqueueIT extends AbstractJobHttpIT {
    @RepeatedTest(5)
    void twentySubmissionsCreateOneJob(TestReporter report) throws Exception {
        int clients = 20;
        var barrier = new CyclicBarrier(clients);
        var key = UUID.randomUUID().toString();
        String request = """
                {"queue":"concurrent","kind":"echo","idempotencyKey":"%s"}
                """.formatted(key);
        List<Callable<HttpResponse<String>>> submissions = new ArrayList<>();
        for (int i = 0; i < clients; i++) {
            submissions.add(() -> {
                barrier.await(10, TimeUnit.SECONDS);
                return post(request);
            });
        }
        var pool = Executors.newFixedThreadPool(clients);
        var ids = new HashSet<UUID>();
        int created = 0;
        int repeated = 0;
        try {
            var responses = pool.invokeAll(submissions, 35, TimeUnit.SECONDS);
            for (var future : responses) {
                var response = future.get();
                var result = body(response);
                if (response.statusCode() == 201) {
                    assertThat(result.required("created").asBoolean()).isTrue();
                    created++;
                } else {
                    assertThat(response.statusCode()).isEqualTo(200);
                    assertThat(result.required("created").asBoolean()).isFalse();
                    repeated++;
                }
                ids.add(UUID.fromString(result.required("job").required("id").asString()));
            }
        } finally {
            pool.shutdownNow();
            assertThat(pool.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
        assertThat(created).isOne();
        assertThat(repeated).isEqualTo(19);
        assertThat(ids).hasSize(1);
        assertThat(countKey("concurrent", key)).isOne();
        assertThat(jdbc.sql("SELECT count(*) FROM job_attempts WHERE job_id=:id")
                .param("id", ids.iterator().next()).query(Long.class).single()).isZero();
        report.publishEntry("distribution", "201/true=1, 200/false=19, distinct IDs=1, rows=1, history=0");
    }
}
