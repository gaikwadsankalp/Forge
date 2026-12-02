package com.forge.service;

import java.util.List;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import com.forge.domain.Job;
import com.forge.domain.JobAttempt;
import com.forge.store.JobRepository;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
public class JobAdminService {
    public record Details(Job job, List<JobAttempt> attempts) {}

    private final JobRepository jobs;

    public JobAdminService(JobRepository jobs) {
        this.jobs = jobs;
    }

    @Transactional
    public Details replay(UUID id) {
        var replayed = jobs.replayDead(id);
        if (replayed.isPresent()) {
            return new Details(replayed.get(), jobs.findAttempts(id));
        }
        if (jobs.findById(id).isEmpty()) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Job not found.");
        }
        throw new ResponseStatusException(HttpStatus.CONFLICT, "Only a dead job can be replayed.");
    }

    @Transactional(readOnly = true)
    public List<Job> list(String queue, String status, Instant afterTime, UUID afterId, int limit) {
        return jobs.list(queue, status, afterTime, afterId, limit);
    }

    @Transactional(readOnly = true)
    public Optional<Details> find(UUID id) {
        return jobs.findById(id).map(job -> new Details(job, jobs.findAttempts(id)));
    }
}
