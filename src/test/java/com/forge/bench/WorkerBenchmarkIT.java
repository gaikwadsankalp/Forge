package com.forge.bench;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import com.forge.store.JobRepository;
import com.forge.worker.JobContext;
import com.forge.worker.JobHandler;
import com.forge.worker.RuntimeTestSupport;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.test.context.TestPropertySource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@Tag("bench")
@TestPropertySource(properties = {"spring.flyway.schemas=bench", "spring.datasource.hikari.schema=bench",
        "spring.datasource.hikari.maximum-pool-size=28", "forge.worker.poll-min=5ms", "forge.worker.poll-max=50ms"})
class WorkerBenchmarkIT extends RuntimeTestSupport {
    private static final int JOBS = 20_000;

    static Stream<Arguments> matrix() {
        return Stream.of(0, 20).flatMap(delay -> Stream.of(1, 2, 4, 8).flatMap(workers ->
                IntStream.rangeClosed(1, 3).mapToObj(run -> Arguments.of(delay, workers, run))));
    }

    @ParameterizedTest
    @MethodSource("matrix")
    void measure(int delay, int workers, int run) {
        jdbc.sql("CREATE TABLE IF NOT EXISTS execution_ledger(job_id uuid NOT NULL)").update();
        jdbc.sql("TRUNCATE jobs, job_attempts, execution_ledger").update();
        var latencies = new ConcurrentLinkedQueue<Long>();
        JobRepository measured = (JobRepository) Proxy.newProxyInstance(JobRepository.class.getClassLoader(),
                new Class<?>[]{JobRepository.class}, (proxy, method, args) -> {
                    long start = System.nanoTime();
                    try {
                        Object result = method.invoke(jobs, args);
                        if (method.getName().equals("claimNext") && ((Optional<?>) result).isPresent()) {
                            latencies.add(System.nanoTime() - start);
                        }
                        return result;
                    } catch (InvocationTargetException ex) {
                        throw ex.getCause();
                    }
                });
        var handler = new JobHandler() {
            public String kind() { return "bench"; }
            public void handle(JobContext job) throws InterruptedException {
                jdbc.sql("INSERT INTO execution_ledger(job_id) VALUES (:id)").param("id", job.jobId()).update();
                if (delay > 0) Thread.sleep(delay);
            }
        };
        for (int i = 0; i < workers; i++) new TestRuntime("bench", handler, measured);
        long start = System.nanoTime();
        jdbc.sql("INSERT INTO jobs(queue, kind) SELECT 'bench','bench' FROM generate_series(1,:n)")
                .param("n", JOBS).update();
        await().pollInterval(Duration.ofMillis(100)).atMost(Duration.ofMinutes(15)).until(() ->
                jdbc.sql("SELECT count(*) FROM jobs WHERE status='succeeded'").query(Integer.class).single() == JOBS);
        double seconds = (System.nanoTime() - start) / 1e9;
        int duplicates = jdbc.sql("SELECT count(*) - count(DISTINCT job_id) FROM execution_ledger")
                .query(Integer.class).single();
        assertThat(duplicates).isZero();
        assertThat(jdbc.sql("SELECT count(*) FROM execution_ledger").query(Integer.class).single()).isEqualTo(JOBS);
        long[] sorted = latencies.stream().mapToLong(Long::longValue).sorted().toArray();
        assertThat(sorted.length).isEqualTo(JOBS);
        System.out.printf(Locale.ROOT, "FORGE_BENCH delay=%d workers=%d run=%d jobsPerSec=%.2f p50Ms=%.3f p95Ms=%.3f duplicates=%d%n",
                delay, workers, run, JOBS / seconds, sorted[JOBS / 2 - 1] / 1e6, sorted[JOBS * 95 / 100 - 1] / 1e6, duplicates);
    }
}
