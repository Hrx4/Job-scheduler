package com.jobscheduler.common.execution;

/**
 * Runs one job type. Must be idempotent: the same run can be delivered more than once,
 * so pass {@link JobContext#idempotencyKey()} to anything with side effects.
 *
 * <p>Throw {@link NonRetryableException} for errors a retry cannot fix (bad payload, 4xx).
 * Any other exception is retried with backoff. Long handlers should respond to interrupts:
 * the thread is interrupted on timeout.
 */
public interface JobHandler {

    String type();

    void handle(JobContext ctx) throws Exception;

    /**
     * Job timeout used when a submit request gives none (ADR-012). A handler with its own bound (an HTTP
     * request timeout) should return a bit more than that bound, so its clearer error fires first and the
     * job timeout is only a backstop. A hung job holds a handler slot until this fires.
     */
    default int defaultTimeoutSeconds() {
        return 300;
    }
}
