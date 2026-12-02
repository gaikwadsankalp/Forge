package com.forge.store;

import java.util.UUID;

import com.forge.integration.AbstractPostgresIT;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.support.TransactionTemplate;

import static org.assertj.core.api.Assertions.assertThat;

@Tag("bench")
@TestPropertySource(properties = {"spring.flyway.schemas=planbench", "spring.datasource.hikari.schema=planbench"})
class ClaimPlanIT extends AbstractPostgresIT {
    @Test
    void explainProductionClaim(@Autowired JdbcClient jdbc, @Autowired TransactionTemplate transactions) {
        transactions.executeWithoutResult(tx -> {
            jdbc.sql("""
                    INSERT INTO jobs(queue, kind, priority, run_at)
                    SELECT 'bench', 'noop', n % 10, now() - n * interval '1 millisecond'
                    FROM generate_series(1,100000) n
                    """).update();
            jdbc.sql("ANALYZE jobs").update();
            String plan = String.join("\n", jdbc.sql("EXPLAIN (ANALYZE, BUFFERS) " + JdbcJobRepository.CLAIM)
                    .param("queue", "bench").param("worker", UUID.randomUUID().toString()).param("duration", "PT30S")
                    .query(String.class).list());
            System.out.println("FORGE_PLAN_BEGIN\n" + plan + "\nFORGE_PLAN_END");
            assertThat(plan).contains("Index Scan using jobs_ready", "LockRows");
            tx.setRollbackOnly();
        });
    }
}
