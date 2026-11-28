package com.forge.service;

import com.forge.domain.EnqueueCommand;
import com.forge.domain.Job;
import com.forge.store.JobRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class EnqueueService {
    public record Result(boolean created, Job job) {}

    private final JobRepository jobs;

    public EnqueueService(JobRepository jobs) {
        this.jobs = jobs;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Result enqueue(EnqueueCommand command) {
        var inserted = jobs.insertIfAbsent(command);
        if (inserted.isPresent()) {
            return new Result(true, inserted.get());
        }
        // READ COMMITTED gives this statement a fresh snapshot after a conflicting insert commits.
        Job existing = jobs.findByIdempotencyKey(command.queue(), command.idempotencyKey())
                .orElseThrow(() -> new IllegalStateException("Conflicting job could not be read"));
        return new Result(false, existing);
    }
}
