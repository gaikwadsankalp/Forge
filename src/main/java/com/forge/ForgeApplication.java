package com.forge;

import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.random.RandomGenerator;

import com.forge.config.ForgeProperties;
import com.forge.reliability.BackoffCalculator;
import com.forge.worker.WorkerRuntime;
import com.zaxxer.hikari.HikariDataSource;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.context.LifecycleProperties;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.jdbc.autoconfigure.DataSourceProperties;
import org.springframework.boot.web.server.context.WebServerGracefulShutdownLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.support.DefaultLifecycleProcessor;

@SpringBootApplication
@EnableConfigurationProperties(ForgeProperties.class)
public class ForgeApplication {
    public static void main(String[] args) {
        SpringApplication.run(ForgeApplication.class, args);
    }

    @Bean
    SmartInitializingSingleton workerShutdownBudget(DefaultLifecycleProcessor lifecycle, LifecycleProperties spring,
                                                   ForgeProperties config) {
        return () -> {
            if (config.worker().enabled()) {
                long drain = TimeUnit.MILLISECONDS.convert(config.worker().drainTimeout());
                long allowance = WorkerRuntime.CLEANUP_TIMEOUT.plusSeconds(1).toMillis();
                long budget = Math.min(drain, Long.MAX_VALUE - allowance) + allowance;
                lifecycle.setTimeoutForShutdownPhase(WebServerGracefulShutdownLifecycle.SMART_LIFECYCLE_PHASE,
                        Math.max(budget, TimeUnit.MILLISECONDS.convert(spring.getTimeoutPerShutdownPhase())));
            }
        };
    }

    @Bean
    RandomGenerator retryRandom() {
        return new Random();
    }

    @Bean
    BackoffCalculator backoffCalculator(ForgeProperties config, RandomGenerator random) {
        return new BackoffCalculator(config.retry().base(), config.retry().cap(), random);
    }

    @Bean
    @ConfigurationProperties("spring.datasource.hikari")
    HikariDataSource dataSource(DataSourceProperties database, ForgeProperties forge) {
        var pool = database.initializeDataSourceBuilder().type(HikariDataSource.class).build();
        pool.setMaximumPoolSize(Math.addExact(forge.worker().concurrency(), 4));
        return pool;
    }
}
