package com.forge;

import com.forge.config.ForgeProperties;
import com.forge.integration.AbstractPostgresIT;
import com.zaxxer.hikari.HikariDataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = "forge.worker.concurrency=7")
class ForgeApplicationTests extends AbstractPostgresIT {
    @Test
    void connectsToPostgresWithConfiguredPool(@Autowired JdbcClient jdbc, @Autowired HikariDataSource pool,
                                              @Autowired Flyway flyway, @Autowired ForgeProperties forge) {
        assertThat(forge.worker().concurrency()).isEqualTo(7);
        assertThat(pool.getMaximumPoolSize()).isEqualTo(11);
        assertThat(pool.getPoolName()).isEqualTo("ForgePool");
        assertThat(jdbc.sql("select version()").query(String.class).single()).startsWith("PostgreSQL ");
        assertThat(flyway.info().pending()).isEmpty();
    }
}
