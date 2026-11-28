package com.forge.api.dto;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;

import com.forge.domain.EnqueueCommand;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.JsonNode;

public record EnqueueRequest(@NotBlank String kind, @NotBlank String queue, JsonNode payload,
                            Integer priority, String runAt, @Min(1) Integer maxAttempts,
                            @Pattern(regexp = "(?s).*[^\\p{javaWhitespace}].*", message = "must not be blank")
                            String idempotencyKey) {
    public EnqueueRequest {
        if (queue == null) {
            queue = "default";
        }
    }

    public EnqueueCommand toCommand(int defaultMaxAttempts) {
        Instant schedule;
        try {
            schedule = runAt == null ? null : OffsetDateTime.parse(runAt).toInstant();
        } catch (DateTimeParseException ex) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "runAt requires an ISO-8601 timestamp with an offset.");
        }
        return new EnqueueCommand(queue, kind, payload == null || payload.isNull() ? "{}" : payload.toString(),
                priority == null ? 0 : priority, schedule, maxAttempts == null ? defaultMaxAttempts : maxAttempts,
                idempotencyKey);
    }
}
