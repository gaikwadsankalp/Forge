package com.forge.worker;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.random.RandomGenerator;

import com.forge.config.ForgeProperties;
import com.forge.integration.AbstractPostgresIT;
import com.forge.reliability.BackoffCalculator;
import com.forge.reliability.LeaseSweeper;
import com.forge.store.JobRepository;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterEach;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

public abstract class RuntimeTestSupport extends AbstractPostgresIT {
    @Autowired protected JobRepository jobs;
    @Autowired protected JdbcClient jdbc;
    @Autowired protected HikariDataSource pool;
    @Autowired private ForgeProperties properties;
    @Autowired private PlatformTransactionManager transactions;
    @Autowired private BackoffCalculator backoff;
    @Autowired private RandomGenerator random;
    private final List<WorkerRuntime> started = new ArrayList<>();
    private final Set<Thread> observed = new HashSet<>();

    protected final class TestRuntime {
        public final Thread worker;
        private final HeartbeatManager heartbeat;
        private final LeaseSweeper sweeper;

        public TestRuntime(String queue, JobHandler handler, JobRepository repository) {
            var settings = properties.worker();
            var config = new ForgeProperties(properties.api(), new ForgeProperties.Worker(true, List.of(queue), 1,
                    settings.pollMin(), settings.pollMax(), settings.drainTimeout()), properties.lease(),
                    properties.sweeper(), properties.retry());
            heartbeat = new HeartbeatManager(repository, config);
            sweeper = new LeaseSweeper(repository, config);
            var runtime = new WorkerRuntime(repository, config, transactions, new HandlerRegistry(List.of(handler)),
                    heartbeat, sweeper, backoff, random);
            started.add(runtime);
            var before = liveThreads();
            runtime.start();
            var added = liveThreads();
            added.removeAll(before);
            observed.addAll(added);
            assertThat(added).hasSize(3).noneMatch(Thread::isVirtual);
            assertThat(added).extracting(Thread::getName).contains("forge-heartbeat", "forge-sweeper");
            worker = added.stream().filter(t -> t.getName().endsWith("-worker-1")).findFirst().orElseThrow();
        }

        public void disconnectSchedulers() {
            heartbeat.stop();
            sweeper.stop();
        }

        public void resumeSweeper() {
            var before = liveThreads();
            sweeper.start();
            var added = liveThreads();
            added.removeAll(before);
            observed.addAll(added);
            assertThat(added).extracting(Thread::getName).containsExactly("forge-sweeper");
        }
    }

    private Set<Thread> liveThreads() {
        var threads = new HashSet<>(Thread.getAllStackTraces().keySet());
        threads.removeIf(t -> !t.getName().startsWith("forge-"));
        return threads;
    }

    @AfterEach
    void terminateRuntimes() {
        try {
            LoggerFactory.getLogger(getClass()).info("Before cleanup jobs={} liveThreads={}",
                    jdbc.sql("SELECT queue,status,count(*) FROM jobs GROUP BY queue,status").query().listOfRows(),
                    liveThreads().stream().map(t -> t.getName() + "#" + t.threadId()).sorted().toList());
        } finally {
            assertAll(started.stream().map(runtime -> runtime::stop));
        }
        assertThat(observed).noneMatch(Thread::isAlive);
        await().atMost(Duration.ofSeconds(5)).until(() ->
                liveThreads().isEmpty() && pool.getHikariPoolMXBean().getActiveConnections() == 0);
    }
}
