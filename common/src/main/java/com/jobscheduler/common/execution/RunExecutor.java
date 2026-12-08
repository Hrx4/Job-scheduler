package com.jobscheduler.common.execution;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.jobscheduler.common.domain.AttemptOutcome;
import com.jobscheduler.common.domain.Job;
import com.jobscheduler.common.domain.JobRun;
import com.jobscheduler.common.domain.RunStatus;
import com.jobscheduler.common.metrics.LatencyTimers;
import com.jobscheduler.common.repo.AttemptRepository;
import com.jobscheduler.common.repo.JobRepository;
import com.jobscheduler.common.repo.RunRepository;
import com.jobscheduler.common.util.Times;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Runs one already-claimed run (status RUNNING, leased to this worker) to completion:
 * records the attempt, calls the handler with a timeout, then does a fenced state update.
 * Shared by the in-process worker now and the Kafka worker later.
 */
@Component
public class RunExecutor {

    private static final Logger log = LoggerFactory.getLogger(RunExecutor.class);
    private static final int MAX_ERROR_LENGTH = 4000;

    private final JobRepository jobs;
    private final RunRepository runs;
    private final AttemptRepository attempts;
    private final HandlerRegistry handlers;
    private final Backoff backoff;
    private final ObjectMapper mapper;
    private final TransactionTemplate tx;
    private final MeterRegistry meters;
    private final int leaseSeconds;
    private final long heartbeatNanos;
    private final ExecutorService handlerPool = Executors.newVirtualThreadPerTaskExecutor();

    public RunExecutor(JobRepository jobs, RunRepository runs, AttemptRepository attempts,
                       HandlerRegistry handlers, Backoff backoff, ObjectMapper mapper, TransactionTemplate tx,
                       MeterRegistry meters,
                       @Value("${jobs.lease-seconds:20}") int leaseSeconds,
                       @Value("${jobs.heartbeat-interval-ms:5000}") long heartbeatIntervalMs) {
        this.jobs = jobs;
        this.runs = runs;
        this.attempts = attempts;
        this.handlers = handlers;
        this.backoff = backoff;
        this.mapper = mapper;
        this.tx = tx;
        this.meters = meters;
        this.leaseSeconds = leaseSeconds;
        this.heartbeatNanos = TimeUnit.MILLISECONDS.toNanos(heartbeatIntervalMs);
        // Create every series at 0 now. A series born at its first event loses that event in rate()/increase():
        // Prometheus first sees it already at N and treats N as the start value (measured: a 101-job burst showed as ~1).
        LatencyTimers.lease(meters, "job_heartbeat_gap");
        for (String result : new String[] {"ok", "lost", "error"}) {
            meters.counter("job_heartbeats_total", "result", result);
        }
        for (String type : handlers.types()) {
            LatencyTimers.slow(meters, "job_start_delay", "type", type);
            meters.counter("job_results_discarded_total", "type", type);
            for (AttemptOutcome outcome : AttemptOutcome.values()) {
                LatencyTimers.slow(meters, "job_run_duration", "type", type, "outcome", outcome.name());
            }
        }
    }

    public void execute(JobRun run, String workerId) {
        MDC.put("runId", run.id().toString());
        try {
            Job job = jobs.findById(run.jobId())
                    .orElseThrow(() -> new IllegalStateException("Job not found: " + run.jobId()));
            recordStartDelay(job, run);
            long attemptId = attempts.start(run.id(), run.attemptCount(), workerId);
            long started = System.nanoTime();
            Result result = invoke(job, run, workerId);
            LatencyTimers.slow(meters, "job_run_duration", "type", job.type(), "outcome", result.outcome().name())
                    .record(Duration.ofNanos(System.nanoTime() - started));
            tx.executeWithoutResult(s -> complete(job, run, workerId, attemptId, result));
        } finally {
            MDC.remove("runId");
        }
    }

    /**
     * How late this attempt started vs when it was meant to: now - next_attempt_at. For a first try that is the
     * due time, for a retry the backoff time, for a reaped run it includes the lost lease. The main SLO metric.
     */
    private void recordStartDelay(Job job, JobRun run) {
        Duration delay = Duration.between(run.nextAttemptAt(), Times.now());
        LatencyTimers.slow(meters, "job_start_delay", "type", job.type())
                .record(delay.isNegative() ? Duration.ZERO : delay); // clock skew between hosts
    }

    /**
     * Waits for the handler in heartbeat-sized slices. After each slice:
     * past the job timeout → TIMED_OUT; otherwise extend the lease, and if this worker no longer
     * owns the run (cancelled, or lease taken over) → interrupt the handler, ABANDONED.
     */
    private Result invoke(Job job, JobRun run, String workerId) {
        Future<?> future;
        try {
            JobHandler handler = handlers.get(job.type());
            JobContext ctx = new JobContext(run.id(), job.id(), run.attemptCount(), mapper.readTree(job.payload()));
            future = handlerPool.submit(() -> {
                handler.handle(ctx);
                return null;
            });
        } catch (Exception e) {
            return Result.failed(e);
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(job.timeoutSeconds());
        long[] lastRenewal = {System.nanoTime()};   // the claim set the lease just before this
        try {
            while (true) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    future.cancel(true);
                    return new Result(AttemptOutcome.TIMED_OUT, "Timed out after " + job.timeoutSeconds() + " s", true);
                }
                try {
                    future.get(Math.min(remaining, heartbeatNanos), TimeUnit.NANOSECONDS);
                    return Result.SUCCESS;
                } catch (TimeoutException slice) {
                    if (System.nanoTime() < deadline && !heartbeat(run, workerId, lastRenewal)) {
                        future.cancel(true);
                        return new Result(AttemptOutcome.ABANDONED,
                                "Stopped: run was cancelled or its lease was taken over", false);
                    }
                }
            }
        } catch (ExecutionException e) {
            return Result.failed(e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            future.cancel(true);
            return new Result(AttemptOutcome.FAILED, "Worker interrupted", true);
        }
    }

    /** True = still ours. A DB error counts as still ours: retry next beat; the lease covers 3 missed beats. */
    private boolean heartbeat(JobRun run, String workerId, long[] lastRenewal) {
        try {
            boolean ours = runs.extendLease(run.id(), workerId, run.attemptCount(), leaseSeconds);
            if (ours) {
                // Gap between two lease renewals, measured after the UPDATE returns, so it includes DB and pool
                // wait. If a gap ever exceeds the lease, the reaper may take a healthy run: lease − max gap is
                // the safety margin (ADR-009).
                long now = System.nanoTime();
                LatencyTimers.lease(meters, "job_heartbeat_gap").record(Duration.ofNanos(now - lastRenewal[0]));
                lastRenewal[0] = now;
            }
            meters.counter("job_heartbeats_total", "result", ours ? "ok" : "lost").increment();
            return ours;
        } catch (DataAccessException e) {
            meters.counter("job_heartbeats_total", "result", "error").increment();
            log.warn("Heartbeat failed, will retry: {}", e.getMessage());
            return true;
        }
    }

    private void complete(Job job, JobRun run, String workerId, long attemptId, Result result) {
        attempts.finish(attemptId, result.outcome(), result.error());

        RunStatus next;
        OffsetDateTime nextAttemptAt = null;
        if (result.outcome() == AttemptOutcome.SUCCEEDED) {
            next = RunStatus.SUCCEEDED;
        } else if (result.retryable() && run.attemptsUsed() <= job.maxRetries()) {
            next = RunStatus.PENDING;
            nextAttemptAt = Times.now().plus(backoff.delay(run.attemptsUsed()));
        } else {
            next = RunStatus.DEAD;
        }

        boolean owned = runs.complete(run.id(), workerId, run.attemptCount(), next, nextAttemptAt);
        if (!owned) {
            meters.counter("job_results_discarded_total", "type", job.type()).increment();
            log.warn("Attempt {} lost its lease or the run was cancelled; result {} discarded",
                    run.attemptCount(), result.outcome());
        } else if (next == RunStatus.PENDING) {
            log.info("Attempt {} {}; retry at {}: {}", run.attemptCount(), result.outcome(), nextAttemptAt, result.error());
        } else {
            log.info("Attempt {} {} -> run {}{}", run.attemptCount(), result.outcome(), next,
                    result.error() == null ? "" : ": " + result.error());
        }
    }

    @PreDestroy
    void shutdown() {
        handlerPool.shutdownNow();
    }

    private record Result(AttemptOutcome outcome, String error, boolean retryable) {
        static final Result SUCCESS = new Result(AttemptOutcome.SUCCEEDED, null, false);

        static Result failed(Throwable t) {
            String msg = t.getClass().getSimpleName() + (t.getMessage() == null ? "" : ": " + t.getMessage());
            if (msg.length() > MAX_ERROR_LENGTH) {
                msg = msg.substring(0, MAX_ERROR_LENGTH);
            }
            return new Result(AttemptOutcome.FAILED, msg, !(t instanceof NonRetryableException));
        }
    }
}
