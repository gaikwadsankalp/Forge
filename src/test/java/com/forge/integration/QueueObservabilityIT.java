package com.forge.integration;

import java.time.Duration;
import java.util.UUID;

import com.forge.store.JobRepository;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.test.context.TestPropertySource;

import static org.assertj.core.api.Assertions.assertThat;

@TestPropertySource(properties = {"spring.flyway.schemas=observability", "spring.datasource.hikari.schema=observability"})
class QueueObservabilityIT extends AbstractJobHttpIT {
    @Autowired JobRepository jobs;
    @Autowired MeterRegistry meters;
    @Autowired TransactionTemplate transactions;

    @Test
    void statsCountScheduledJobsAndMeasureOnlyDueWork() throws Exception {
        String queue = UUID.randomUUID().toString();
        String path = "/v1/queues/" + queue + "/stats";
        assertThat(body(getPath(path))).isEqualTo(json.readTree("""
                {"ready":0,"running":0,"succeeded":0,"dead":0,"oldestReadyAgeSeconds":null}
                """));
        jdbc.sql("""
                INSERT INTO jobs(queue, kind, status, run_at) VALUES
                  (:q,'echo','ready',now()-interval '2 minutes'), (:q,'echo','ready',now()+interval '1 hour'),
                  (:q,'echo','succeeded',now()), (:q,'echo','dead',now()), ('other','echo','ready',now())
                """).param("q", queue).update();
        var stats = body(getPath(path));
        assertThat(stats.get("ready").asLong()).isEqualTo(2);
        assertThat(stats.get("succeeded").asLong()).isOne();
        assertThat(stats.get("dead").asLong()).isOne();
        assertThat(stats.get("oldestReadyAgeSeconds").asLong()).isBetween(120L, 130L);
        jobs.claimNext(queue, "worker", Duration.ofMinutes(1)).orElseThrow();
        stats = body(getPath(path));
        assertThat(stats.get("running").asLong()).isOne();
        assertThat(stats.get("ready").asLong()).isOne();
        assertThat(stats.get("oldestReadyAgeSeconds").isNull()).isTrue();
    }

    @Test
    void metricsFollowCommittedOutcomesAndFencing() throws Exception {
        String queue = UUID.randomUUID().toString();
        var ttl = Duration.ofMinutes(1);
        jdbc.sql("INSERT INTO jobs(queue, kind) SELECT :q, 'test' FROM generate_series(1,3)")
                .param("q", queue).update();
        double claims = count("claimed"), successes = count("succeeded"), retries = count("failed.retry"),
                dead = count("failed.dead"), lost = count("lease.lost"), expired = count("lease.expired");
        long timings = meters.timer("forge.job.duration").count();
        long polls = meters.timer("forge.claim.latency").count();
        transactions.executeWithoutResult(tx -> {
            var job = jobs.claimNext(queue, "rollback", ttl).orElseThrow();
            assertThat(jobs.complete(job.id(), job.leaseId())).isTrue();
            tx.setRollbackOnly();
        });
        assertThat(count("claimed")).isEqualTo(claims);
        assertThat(count("succeeded")).isEqualTo(successes);
        var job = jobs.claimNext(queue, "worker", ttl).orElseThrow();
        assertThat(jobs.complete(job.id(), UUID.randomUUID())).isFalse();
        assertThat(jobs.complete(job.id(), job.leaseId())).isTrue();
        job = jobs.claimNext(queue, "worker", ttl).orElseThrow();
        assertThat(jobs.fail(job.id(), job.leaseId(), "retry", Duration.ZERO, false)).isTrue();
        job = jobs.claimNext(queue, "worker", ttl).orElseThrow();
        assertThat(jobs.fail(job.id(), job.leaseId(), "dead", Duration.ZERO, true)).isTrue();
        job = jobs.claimNext(queue, "worker", ttl).orElseThrow();
        jdbc.sql("UPDATE jobs SET locked_until=now() WHERE id=:id").param("id", job.id()).update();
        assertThat(jobs.heartbeat(job.id(), job.leaseId(), ttl)).isFalse();
        assertThat(jobs.sweepExpired(100)).isGreaterThanOrEqualTo(1);
        assertThat(count("claimed") - claims).isEqualTo(4);
        assertThat(count("succeeded") - successes).isOne();
        assertThat(count("failed.retry") - retries).isOne();
        assertThat(count("failed.dead") - dead).isOne();
        assertThat(count("lease.lost") - lost).isEqualTo(2);
        assertThat(count("lease.expired") - expired).isGreaterThanOrEqualTo(1);
        assertThat(meters.timer("forge.job.duration").count() - timings).isEqualTo(3);
        assertThat(meters.timer("forge.claim.latency").count() - polls).isEqualTo(5);
        assertThat(body(getPath("/actuator/metrics/forge.jobs.claimed")).get("name").asString())
                .isEqualTo("forge.jobs.claimed");
    }

    private double count(String suffix) {
        return meters.counter("forge.jobs." + suffix).count();
    }

    @Test
    void clockReversalKeepsTheCommittedOutcomeAndOmitsTheInvalidDuration() {
        String queue = UUID.randomUUID().toString();
        jdbc.sql("INSERT INTO jobs(queue, kind) VALUES (:q, 'test')").param("q", queue).update();
        var job = jobs.claimNext(queue, "worker", Duration.ofMinutes(1)).orElseThrow();
        jdbc.sql("UPDATE jobs SET started_at=now()+interval '1 minute' WHERE id=:id").param("id", job.id()).update();
        long timings = meters.timer("forge.job.duration").count();
        double successes = count("succeeded");
        assertThat(jobs.complete(job.id(), job.leaseId())).isTrue();
        assertThat(count("succeeded") - successes).isOne();
        assertThat(meters.timer("forge.job.duration").count()).isEqualTo(timings);
        assertThat(jobs.findAttempts(job.id())).hasSize(1);
    }
}
