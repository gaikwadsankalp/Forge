package com.forge.store;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import com.forge.domain.EnqueueCommand;
import com.forge.domain.Job;
import com.forge.domain.JobAttempt;
import com.forge.domain.QueueStats;

public interface JobRepository {
    Job insert(EnqueueCommand command);
    QueueStats stats(String queue);
    Optional<Job> insertIfAbsent(EnqueueCommand command);
    Optional<Job> findByIdempotencyKey(String queue, String key);
    List<JobAttempt> findAttempts(UUID jobId);
    Optional<Job> findById(UUID id);
    List<Job> list(String queue, String status, Instant afterTime, UUID afterId, int limit);
    Optional<Job> claimNext(String queue, String workerId, Duration leaseDuration);
    int sweepExpired(int batchSize);
    boolean heartbeat(UUID jobId, UUID leaseId, Duration leaseDuration);
    boolean complete(UUID jobId, UUID leaseId);
    boolean fail(UUID jobId, UUID leaseId, String error, Duration retryDelay, boolean permanent);
    Optional<Job> replayDead(UUID jobId);
}
