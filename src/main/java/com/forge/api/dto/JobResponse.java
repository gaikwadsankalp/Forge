package com.forge.api.dto;

import java.time.Instant;
import java.util.UUID;

import com.forge.domain.Job;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

public record JobResponse(UUID id, String queue, String kind, JsonNode payload, String status, int priority,
                          Instant runAt, int attempts, long totalAttempts, int maxAttempts, UUID leaseId,
                          String lockedBy, Instant lockedUntil, Instant startedAt, String idempotencyKey,
                          String lastError, Instant createdAt, Instant updatedAt, Instant finishedAt) {
    public static JobResponse from(Job job, ObjectMapper json) {
        return new JobResponse(job.id(), job.queue(), job.kind(), json.readTree(job.payloadJson()),
                job.status().databaseValue(), job.priority(), job.runAt(), job.attempts(), job.totalAttempts(),
                job.maxAttempts(), job.leaseId(), job.lockedBy(), job.lockedUntil(), job.startedAt(),
                job.idempotencyKey(), job.lastError(), job.createdAt(), job.updatedAt(), job.finishedAt());
    }
}
