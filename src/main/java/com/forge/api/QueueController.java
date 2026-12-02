package com.forge.api;

import com.forge.domain.QueueStats;
import com.forge.store.JobRepository;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

@RestController
@ConditionalOnProperty(name = "forge.api.enabled", havingValue = "true", matchIfMissing = true)
public class QueueController {
    private final JobRepository jobs;

    public QueueController(JobRepository jobs) {
        this.jobs = jobs;
    }

    @GetMapping("/v1/queues/{queue}/stats")
    public QueueStats stats(@PathVariable String queue) {
        return jobs.stats(queue);
    }
}
