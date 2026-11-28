package com.forge.domain;

import java.time.Instant;

public record EnqueueCommand(
        String queue,
        String kind,
        String payloadJson,
        int priority,
        Instant runAt,
        int maxAttempts,
        String idempotencyKey) {}
