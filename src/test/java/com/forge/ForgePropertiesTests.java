package com.forge;

import java.time.Duration;

import com.forge.config.ForgeProperties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.context.properties.bind.validation.BindValidationException;
import org.springframework.boot.test.context.ConfigDataApplicationContextInitializer;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

import static org.assertj.core.api.Assertions.assertThat;

class ForgePropertiesTests {
    @Configuration(proxyBeanMethods = false)
    @EnableConfigurationProperties(ForgeProperties.class)
    static class BindingConfig {}

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withInitializer(new ConfigDataApplicationContextInitializer())
            .withUserConfiguration(BindingConfig.class);

    @Test
    void bindsDefaultsFromApplicationYaml() {
        runner.run(context -> {
            var props = context.getBean(ForgeProperties.class);
            assertThat(props.api().enabled()).isTrue();
            assertThat(props.worker().enabled()).isTrue();
            assertThat(props.worker().queues()).containsExactly("default");
            assertThat(props.worker().concurrency()).isEqualTo(4);
            assertThat(props.worker().pollMin()).isEqualTo(Duration.ofMillis(100));
            assertThat(props.worker().pollMax()).isEqualTo(Duration.ofSeconds(2));
            assertThat(props.worker().drainTimeout()).isEqualTo(Duration.ofSeconds(20));
            assertThat(props.lease().duration()).isEqualTo(Duration.ofSeconds(30));
            assertThat(props.lease().heartbeatInterval()).isEqualTo(Duration.ofSeconds(10));
            assertThat(props.lease().maxRuntime()).isEqualTo(Duration.ofMinutes(5));
            assertThat(props.sweeper().interval()).isEqualTo(Duration.ofSeconds(5));
            assertThat(props.sweeper().batch()).isEqualTo(100);
            assertThat(props.retry().base()).isEqualTo(Duration.ofSeconds(2));
            assertThat(props.retry().cap()).isEqualTo(Duration.ofMinutes(5));
            assertThat(props.retry().defaultMaxAttempts()).isEqualTo(5);
        });
    }

    @Test
    void derivesHeartbeatAfterLeaseOverride() {
        runner.withPropertyValues("forge.lease.duration=45s", "forge.worker.queues=mail,bulk",
                "forge.api.enabled=false").run(context -> {
            var props = context.getBean(ForgeProperties.class);
            assertThat(props.api().enabled()).isFalse();
            assertThat(props.worker().queues()).containsExactly("mail", "bulk");
            assertThat(props.lease().heartbeatInterval()).isEqualTo(Duration.ofSeconds(15));
        });
    }

    @Test
    void acceptsExplicitHeartbeat() {
        runner.withPropertyValues("forge.lease.duration=45s", "forge.lease.heartbeat-interval=8s")
                .run(context -> assertThat(context.getBean(ForgeProperties.class).lease().heartbeatInterval())
                        .isEqualTo(Duration.ofSeconds(8)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"forge.sweeper.interval=0s", "forge.sweeper.interval=-1s",
            "forge.sweeper.batch=0", "forge.sweeper.batch=-1"})
    void rejectsNonPositiveSweeperSettings(String override) {
        runner.withPropertyValues(override).run(context ->
                assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(BindValidationException.class));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, -1})
    void rejectsNonPositiveConcurrency(int concurrency) {
        runner.withPropertyValues("forge.worker.concurrency=" + concurrency).run(context ->
                assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(BindValidationException.class));
    }

    @ParameterizedTest
    @ValueSource(strings = {"forge.worker.drain-timeout=-1ms", "forge.worker.drain-timeout=0ms",
            "forge.lease.max-runtime=0ns", "forge.lease.max-runtime=-1ms"})
    void rejectsInvalidShutdownDurations(String setting) {
        runner.withPropertyValues(setting).run(context ->
                assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(BindValidationException.class));
    }

    @Test
    void rejectsReversedPollBounds() {
        runner.withPropertyValues("forge.worker.poll-min=3s").run(context ->
                assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(BindValidationException.class));
    }
}
