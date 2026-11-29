package com.forge.api;

import java.net.URI;
import java.util.List;
import java.util.UUID;

import com.forge.api.dto.EnqueueRequest;
import com.forge.api.dto.JobResponse;
import com.forge.config.ForgeProperties;
import com.forge.domain.JobAttempt;
import com.forge.service.EnqueueService;
import com.forge.service.JobAdminService;
import jakarta.validation.Valid;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import tools.jackson.databind.ObjectMapper;

@RestController
@RequestMapping("/v1/jobs")
@ConditionalOnProperty(name = "forge.api.enabled", havingValue = "true", matchIfMissing = true)
public class JobController {
    public record Enqueued(boolean created, JobResponse job) {}
    public record Details(JobResponse job, List<JobAttempt> attempts) {}

    private final EnqueueService enqueue;
    private final JobAdminService admin;
    private final ForgeProperties properties;
    private final ObjectMapper json;

    public JobController(EnqueueService enqueue, JobAdminService admin, ForgeProperties properties, ObjectMapper json) {
        this.enqueue = enqueue;
        this.admin = admin;
        this.properties = properties;
        this.json = json;
    }

    @PostMapping(consumes = "application/json")
    public ResponseEntity<Enqueued> enqueue(@Valid @RequestBody EnqueueRequest request) {
        var result = enqueue.enqueue(request.toCommand(properties.retry().defaultMaxAttempts()));
        var body = new Enqueued(result.created(), JobResponse.from(result.job(), json));
        return result.created() ? ResponseEntity.created(URI.create("/v1/jobs/" + body.job().id())).body(body)
                : ResponseEntity.ok(body);
    }

    @GetMapping("/{id}")
    public Details get(@PathVariable String id) {
        var result = admin.find(jobId(id)).orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Job not found."));
        return details(result);
    }

    @PostMapping("/{id}/replay")
    public Details replay(@PathVariable String id) {
        return details(admin.replay(jobId(id)));
    }

    private Details details(JobAdminService.Details result) {
        return new Details(JobResponse.from(result.job(), json), result.attempts());
    }

    private static UUID jobId(String id) {
        UUID uuid;
        try {
            uuid = UUID.fromString(id);
        } catch (IllegalArgumentException ex) {
            throw invalidId();
        }
        if (!uuid.toString().equalsIgnoreCase(id)) {
            throw invalidId();
        }
        return uuid;
    }

    private static ResponseStatusException invalidId() {
        return new ResponseStatusException(HttpStatus.BAD_REQUEST, "Job id must be a UUID.");
    }
}
