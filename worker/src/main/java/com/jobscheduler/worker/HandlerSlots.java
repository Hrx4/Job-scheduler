package com.jobscheduler.worker;

import com.jobscheduler.common.domain.Priority;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * The worker's handler slots, with a reserve for HIGH priority (ADR-010).
 *
 * <p>Two semaphores: {@code all} has every slot; {@code shared} has {@code total - reserve}. HIGH takes from
 * {@code all} only. NORMAL and LOW must take from {@code shared} first, so together they can never hold more than
 * {@code total - reserve} slots, and a HIGH job always finds a slot within one job's run time even when the worker
 * is flooded with NORMAL work. Separate topics alone did not give that: a full worker still made HIGH wait.
 *
 * <p>NORMAL and LOW share their pool with no order between them; only HIGH is protected.
 */
public class HandlerSlots {

    private final int total;
    private final Semaphore all;
    private final Semaphore shared;

    public HandlerSlots(int total, int highReserve) {
        if (highReserve < 0 || highReserve >= total) {
            throw new IllegalArgumentException("highReserve must be in [0, total): " + highReserve + " of " + total);
        }
        this.total = total;
        this.all = new Semaphore(total);
        this.shared = new Semaphore(total - highReserve);
    }

    /** Waits up to {@code waitMs} in total for a slot this priority may use. False = still full, nack. */
    public boolean tryAcquire(Priority priority, long waitMs) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitMs);
        if (priority != Priority.HIGH && !shared.tryAcquire(waitMs, TimeUnit.MILLISECONDS)) {
            return false;
        }
        long left = Math.max(0, deadline - System.nanoTime());
        if (all.tryAcquire(left, TimeUnit.NANOSECONDS)) {
            return true;
        }
        if (priority != Priority.HIGH) {
            shared.release(); // got the shared permit but no slot: give it back
        }
        return false;
    }

    public void release(Priority priority) {
        all.release();
        if (priority != Priority.HIGH) {
            shared.release();
        }
    }

    public int total() {
        return total;
    }

    public int busy() {
        return total - all.availablePermits();
    }
}
