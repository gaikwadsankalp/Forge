package com.forge.reliability;

import com.forge.config.ForgeProperties;
import com.forge.store.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "forge.worker.enabled", havingValue = "true", matchIfMissing = true)
public class LeaseSweeper {
    private static final Logger log = LoggerFactory.getLogger(LeaseSweeper.class);
    private final JobRepository jobs;
    private final ForgeProperties.Sweeper config;
    private final FixedDelayTask task = new FixedDelayTask("forge-sweeper");

    public LeaseSweeper(JobRepository jobs, ForgeProperties properties) {
        this.jobs = jobs;
        this.config = properties.sweeper();
    }

    public void start() {
        task.start(config.interval(), this::sweep);
    }

    public Thread requestStop() {
        return task.requestStop();
    }

    public void stop() {
        task.stop();
    }

    private void sweep() {
        try {
            int recovered = jobs.sweepExpired(config.batch());
            if (recovered > 0) {
                log.info("Recovered {} expired job executions", recovered);
            }
        } catch (RuntimeException ex) {
            log.warn("Expired-job sweep failed ({})", ex.getClass().getSimpleName());
        }
    }
}
