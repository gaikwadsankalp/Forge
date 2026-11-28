package com.forge.store;

import java.util.Optional;
import java.util.UUID;

import com.forge.domain.EnqueueCommand;
import com.forge.domain.Job;

public interface JobRepository {
    Job insert(EnqueueCommand command);
    Optional<Job> findById(UUID id);
}
