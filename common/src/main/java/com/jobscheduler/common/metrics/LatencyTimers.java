package com.jobscheduler.common.metrics;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;

/**
 * Timers published as Prometheus histograms with fixed buckets, so Grafana can compute p50/p95/p99
 * across all instances with histogram_quantile. Fixed buckets (not Micrometer's ~70 default ones)
 * keep the series count small; the edges match the SLO questions we ask (is it under 1 s? 5 s?).
 */
public final class LatencyTimers {

    /** For fast steps: a claim, a poll. */
    private static final Duration[] FAST = millis(1, 2, 5, 10, 25, 50, 100, 250, 500, 1000, 2500);

    /** For waits and job runs: start delay, handler time. */
    private static final Duration[] SLOW = millis(10, 50, 100, 250, 500, 1000, 2000, 5000, 10_000, 30_000,
            60_000, 300_000, 900_000);

    /** For lease renewals: edges around the heartbeat and lease lengths we test (ADR-009). */
    private static final Duration[] LEASE = millis(1000, 2000, 3000, 4000, 5000, 6000, 8000, 10_000, 11_000,
            12_000, 15_000, 20_000, 30_000, 60_000);

    private LatencyTimers() {
    }

    public static Timer lease(MeterRegistry registry, String name, String... tags) {
        return build(registry, name, LEASE, tags);
    }

    public static Timer fast(MeterRegistry registry, String name, String... tags) {
        return build(registry, name, FAST, tags);
    }

    public static Timer slow(MeterRegistry registry, String name, String... tags) {
        return build(registry, name, SLOW, tags);
    }

    private static Timer build(MeterRegistry registry, String name, Duration[] buckets, String... tags) {
        // register() returns the existing timer when name + tags match, so calling this per event is fine.
        return Timer.builder(name).tags(tags).serviceLevelObjectives(buckets).register(registry);
    }

    private static Duration[] millis(long... values) {
        Duration[] out = new Duration[values.length];
        for (int i = 0; i < values.length; i++) {
            out[i] = Duration.ofMillis(values[i]);
        }
        return out;
    }
}
