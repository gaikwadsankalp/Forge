package com.forge.domain;

import java.time.Instant;
import java.util.UUID;

public record JobAttempt(
        long id,
        UUID jobId,
        long attemptNo,
        String workerId,
        Instant startedAt,
        Instant finishedAt,
        String outcome,
        String error) {}
