package com.jobscheduler.scheduler;

import com.jobscheduler.common.repo.RunRepository;
import com.jobscheduler.common.repo.RunRepository.Backlog;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Backlog gauges, read from Postgres (the source of truth) every few seconds rather than on each scrape,
 * so N Prometheus scrapes never become N table scans.
 *
 * <ul>
 *   <li>{@code runs_backlog{state=due|queued|running|dead}}: due = PENDING and past its time, waiting for the poller.
 *   <li>{@code runs_oldest_due_seconds}: age of the oldest due run. Near 0 = keeping up; climbing = falling behind.
 *       This is the one to alert on.
 * </ul>
 * With several schedulers every instance reports the same numbers: use max(), not sum(), in Grafana.
 */
@Component
public class BacklogGauges {

    private static final Logger log = LoggerFactory.getLogger(BacklogGauges.class);

    private final RunRepository runs;
    private final AtomicReference<Backlog> last = new AtomicReference<>(new Backlog(0, 0, 0, 0, 0));

    public BacklogGauges(RunRepository runs, MeterRegistry meters) {
        this.runs = runs;
        gauge(meters, "due", b -> b.due());
        gauge(meters, "queued", b -> b.queued());
        gauge(meters, "running", b -> b.running());
        gauge(meters, "dead", b -> b.dead());
        Gauge.builder("runs_oldest_due_seconds", last, ref -> ref.get().oldestDueSeconds()).register(meters);
    }

    @Scheduled(fixedDelayString = "${scheduler.backlog-interval-ms:5000}")
    public void refresh() {
        try {
            last.set(runs.backlog());
        } catch (RuntimeException e) {
            log.warn("Backlog query failed; gauges keep the last value: {}", e.getMessage());
        }
    }

    private void gauge(MeterRegistry meters, String state, java.util.function.ToDoubleFunction<Backlog> value) {
        Gauge.builder("runs_backlog", last, ref -> value.applyAsDouble(ref.get())).tag("state", state)
                .register(meters);
    }
}
