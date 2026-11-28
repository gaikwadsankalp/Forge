package com.forge.service;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import com.forge.domain.Job;
import com.forge.domain.JobAttempt;
import com.forge.store.JobRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class JobAdminService {
    public record Details(Job job, List<JobAttempt> attempts) {}

    private final JobRepository jobs;

    public JobAdminService(JobRepository jobs) {
        this.jobs = jobs;
    }

    @Transactional(readOnly = true)
    public Optional<Details> find(UUID id) {
        return jobs.findById(id).map(job -> new Details(job, jobs.findAttempts(id)));
    }
}
