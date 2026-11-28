package com.forge.domain;

import java.time.Instant;
import java.util.UUID;

public record Job(
        UUID id,
        String queue,
        String kind,
        String payloadJson,
        JobStatus status,
        int priority,
        Instant runAt,
        int attempts,
        long totalAttempts,
        int maxAttempts,
        UUID leaseId,
        String lockedBy,
        Instant lockedUntil,
        Instant startedAt,
        String idempotencyKey,
        String lastError,
        Instant createdAt,
        Instant updatedAt,
        Instant finishedAt) {}
