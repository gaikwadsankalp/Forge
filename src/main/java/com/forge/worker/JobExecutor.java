package com.forge.worker;

import java.time.Duration;

import com.forge.domain.Job;
import com.forge.reliability.BackoffCalculator;
import com.forge.store.JobRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class JobExecutor {
    private static final Logger log = LoggerFactory.getLogger(JobExecutor.class);
    private final JobRepository jobs;
    private final HandlerRegistry handlers;
    private final HeartbeatManager heartbeats;
    private final BackoffCalculator backoff;

    JobExecutor(JobRepository jobs, HandlerRegistry handlers, HeartbeatManager heartbeats, BackoffCalculator backoff) {
        this.jobs = jobs;
        this.handlers = handlers;
        this.heartbeats = heartbeats;
        this.backoff = backoff;
    }

    void execute(Job job) throws InterruptedException {
        var execution = new RunningJob(job, Thread.currentThread());
        if (!heartbeats.register(execution)) {
            // The claim committed after forced shutdown. Leave its lease for the sweeper.
            return;
        }
        try {
            handle(job, execution);
        } finally {
            heartbeats.deregister(execution);
        }
    }

    private void handle(Job job, RunningJob execution) throws InterruptedException {
        var context = new JobContext(job.id(), job.kind(), job.payloadJson(), job.attempts(),
                job.leaseId(), execution::leaseLost);
        try {
            handlers.resolve(job.kind()).handle(context);
        } catch (InterruptedException ex) {
            try {
                recordFailure(job, execution, "Handler interrupted", false);
            } finally {
                Thread.currentThread().interrupt();
            }
            throw ex;
        } catch (Exception ex) {
            String error = ex.getMessage() == null ? ex.getClass().getSimpleName() : ex.getMessage();
            recordFailure(job, execution, error, ex instanceof PermanentJobException);
            return;
        }
        if (heartbeats.beginOutcome(execution) && !jobs.complete(job.id(), job.leaseId())) {
            logLeaseLoss(job, "complete");
        }
    }

    private void recordFailure(Job job, RunningJob execution, String error, boolean permanent) {
        if (!heartbeats.beginOutcome(execution)) {
            return;
        }
        log.warn("Handler failed for job {} on attempt {}", job.id(), job.attempts());
        Duration delay = !permanent && job.attempts() < job.maxAttempts() ? backoff.delay(job.attempts()) : Duration.ZERO;
        if (!jobs.fail(job.id(), job.leaseId(), error, delay, permanent)) {
            logLeaseLoss(job, "fail");
        }
    }

    private void logLeaseLoss(Job job, String operation) {
        log.warn("Lease lost: operation={} job={} worker={} lease={}", operation, job.id(), job.lockedBy(), job.leaseId());
    }
}
