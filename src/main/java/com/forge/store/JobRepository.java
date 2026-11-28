package com.forge.store;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import com.forge.domain.EnqueueCommand;
import com.forge.domain.Job;
import com.forge.domain.JobAttempt;

public interface JobRepository {
    Job insert(EnqueueCommand command);
    Optional<Job> insertIfAbsent(EnqueueCommand command);
    Optional<Job> findByIdempotencyKey(String queue, String key);
    List<JobAttempt> findAttempts(UUID jobId);
    Optional<Job> findById(UUID id);
}
