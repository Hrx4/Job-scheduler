package com.jobscheduler.worker;

import com.jobscheduler.common.domain.JobRun;
import com.jobscheduler.common.domain.Priority;
import com.jobscheduler.common.execution.RunExecutor;
import com.jobscheduler.common.metrics.LatencyTimers;
import com.jobscheduler.common.messaging.Topics;
import com.jobscheduler.common.repo.RunRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.util.EnumMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Consumes runIds from Kafka and runs them. One listener per priority topic (ADR-010), each with its own consumer
 * threads, so a NORMAL backlog in Kafka never sits in front of a HIGH run. All three share the handler slots, with
 * a reserve only HIGH may use ({@link HandlerSlots}).
 *
 * <ol>
 *   <li>No free handler slot for this priority? Wait up to {@code worker.slot-wait-ms} for one, then nack: Kafka redelivers
 *       the record shortly. Nothing is claimed. (Nacking at once capped throughput at ~100/s: ADR-021.)</li>
 *   <li>Claim in Postgres (QUEUED -> RUNNING). This is the guard against duplicate delivery.</li>
 *   <li>Commit the Kafka offset, only after the claim. A crash before the claim means redelivery.</li>
 *   <li>Run the handler on the handler pool, so the consumer thread keeps polling.</li>
 * </ol>
 */
@Component
public class RunListener {

    private static final Logger log = LoggerFactory.getLogger(RunListener.class);
    private static final Duration BACK_OFF_WHEN_FULL = Duration.ofMillis(200);

    private final RunRepository runs;
    private final RunExecutor executor;
    private final WorkerIdentity identity;
    private final MeterRegistry meters;
    private final int leaseSeconds;
    private final HandlerSlots slots;
    private final long slotWaitMs;
    private final Map<Priority, Counter> nacks = new EnumMap<>(Priority.class);
    private final Map<Priority, Timer> slotWait = new EnumMap<>(Priority.class);
    private final Timer slotHold;
    private final ExecutorService pool;

    public RunListener(RunRepository runs, RunExecutor executor, WorkerIdentity identity, MeterRegistry meters,
                       @Value("${jobs.lease-seconds:20}") int leaseSeconds,
                       @Value("${worker.handler-threads:8}") int handlerThreads,
                       @Value("${worker.high-reserve:2}") int highReserve,
                       @Value("${worker.slot-wait-ms:2000}") long slotWaitMs) {
        this.runs = runs;
        this.executor = executor;
        this.identity = identity;
        this.meters = meters;
        this.leaseSeconds = leaseSeconds;
        this.slots = new HandlerSlots(handlerThreads, highReserve);
        this.slotWaitMs = slotWaitMs;
        for (Priority p : Priority.values()) { // series at 0 from startup, see RunExecutor
            String tag = p.name();
            nacks.put(p, meters.counter("worker_nacks_total", "priority", tag));
            slotWait.put(p, LatencyTimers.fast(meters, "worker_slot_wait", "priority", tag)); // consumer waiting
        }
        this.slotHold = LatencyTimers.slow(meters, "worker_slot_hold");   // whole run incl. DB work around handler
        // Saturation: busy == capacity means new messages are being nacked (ADR-017, ADR-011).
        Gauge.builder("worker_handler_slots", slots, HandlerSlots::total).register(meters);
        Gauge.builder("worker_handler_slots_busy", slots, HandlerSlots::busy).register(meters);
        LatencyTimers.fast(meters, "worker_claim", "result", "claimed");
        LatencyTimers.fast(meters, "worker_claim", "result", "skipped");
        this.pool = Executors.newFixedThreadPool(handlerThreads);
        log.info("Worker {} ready with {} handler threads ({} reserved for HIGH)",
                identity.id(), handlerThreads, highReserve);
    }

    @KafkaListener(topics = Topics.HIGH, concurrency = "${worker.consumers.high:2}")
    public void onHigh(ConsumerRecord<String, String> record, Acknowledgment ack) {
        handle(record, ack, Priority.HIGH);
    }

    @KafkaListener(topics = Topics.NORMAL, concurrency = "${worker.consumers.normal:3}")
    public void onNormal(ConsumerRecord<String, String> record, Acknowledgment ack) {
        handle(record, ack, Priority.NORMAL);
    }

    @KafkaListener(topics = Topics.LOW, concurrency = "${worker.consumers.low:1}")
    public void onLow(ConsumerRecord<String, String> record, Acknowledgment ack) {
        handle(record, ack, Priority.LOW);
    }

    /** The topic decides the slot pool: a run's lane is the topic the scheduler put it on. */
    private void handle(ConsumerRecord<String, String> record, Acknowledgment ack, Priority lane) {
        if (!acquireSlot(lane)) {
            nacks.get(lane).increment();
            ack.nack(BACK_OFF_WHEN_FULL);
            return;
        }
        boolean handedOff = false;
        try {
            UUID runId = parseRunId(record.value());
            if (runId == null) {
                ack.acknowledge(); // poison message: drop it, it can never be claimed
                return;
            }
            long claimStart = System.nanoTime();
            Optional<JobRun> claimed = runs.claimQueued(runId, identity.id(), leaseSeconds);
            LatencyTimers.fast(meters, "worker_claim", "result", claimed.isPresent() ? "claimed" : "skipped")
                    .record(Duration.ofNanos(System.nanoTime() - claimStart));
            ack.acknowledge();
            if (claimed.isEmpty()) {
                log.debug("Run {} not QUEUED (duplicate, cancelled or taken); skipped", runId);
                return;
            }
            JobRun run = claimed.get();
            pool.execute(() -> {
                long holdStart = System.nanoTime();
                try {
                    executor.execute(run, identity.id());
                } catch (Exception e) {
                    // Run stays RUNNING until its lease expires and the reaper (weeks 5-6) recovers it.
                    log.error("Run {} failed outside its handler", run.id(), e);
                } finally {
                    slots.release(lane);
                    slotHold.record(System.nanoTime() - holdStart, TimeUnit.NANOSECONDS);
                }
            });
            handedOff = true;
        } finally {
            if (!handedOff) {
                slots.release(lane);
            }
        }
    }

    /**
     * Bounded wait for a handler slot. Short jobs free a slot within milliseconds, so waiting beats a nack, which
     * pauses this consumer for 200 ms while slots sit idle. The bound keeps long jobs from stalling the poll loop:
     * worst case max-poll-records (50) x 2 s = 100 s, under Kafka's max.poll.interval.ms (300 s).
     */
    private boolean acquireSlot(Priority lane) {
        long start = System.nanoTime();
        try {
            return slots.tryAcquire(lane, slotWaitMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt(); // shutting down: nack, the record is redelivered elsewhere
            return false;
        } finally {
            slotWait.get(lane).record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
        }
    }

    private static UUID parseRunId(String value) {
        try {
            return UUID.fromString(value);
        } catch (RuntimeException e) {
            log.warn("Dropping message with invalid runId: {}", value);
            return null;
        }
    }

    /** Runs after the listener containers stop, so no new work arrives while in-flight runs finish. */
    @PreDestroy
    void stop() throws InterruptedException {
        pool.shutdown();
        if (!pool.awaitTermination(30, TimeUnit.SECONDS)) {
            log.warn("In-flight runs did not finish before shutdown; their leases will expire");
            pool.shutdownNow();
        }
    }
}
