package com.forge.worker;

import java.util.UUID;
import java.util.function.Supplier;

public record JobContext(UUID jobId, String kind, String payloadJson, int attempt, UUID leaseId,
                         Supplier<Boolean> leaseLost) {}
