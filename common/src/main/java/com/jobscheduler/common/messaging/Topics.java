package com.jobscheduler.common.messaging;

import com.jobscheduler.common.domain.Priority;
import java.util.List;

/**
 * Kafka topic names shared by scheduler and worker. One topic per priority (ADR-010): a single FIFO topic
 * made HIGH jobs wait behind the whole NORMAL backlog whenever workers were the bottleneck.
 */
public final class Topics {
    public static final String HIGH = "jobs.high";
    public static final String NORMAL = "jobs.normal";
    public static final String LOW = "jobs.low";
    public static final List<String> ALL = List.of(HIGH, NORMAL, LOW);

    /** Per topic. Caps the consumer threads per priority across all workers. */
    public static final int PARTITIONS = 12;

    private Topics() {
    }

    public static String forPriority(Priority priority) {
        return switch (priority) {
            case HIGH -> HIGH;
            case NORMAL -> NORMAL;
            case LOW -> LOW;
        };
    }
}
