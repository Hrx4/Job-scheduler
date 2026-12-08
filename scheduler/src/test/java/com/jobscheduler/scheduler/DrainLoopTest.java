package com.jobscheduler.scheduler;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayDeque;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

/**
 * ADR-008 drain loop, without Spring: poll again at once only while batches come back full.
 * Uses a fake clock: a real sleep-based version failed on Windows, where sleep(10) can take far longer.
 */
class DrainLoopTest {

    private final AtomicLong clock = new AtomicLong();

    @Test
    void keepsPollingWhileBatchesAreFull() {
        var sizes = new ArrayDeque<>(List.of(10, 10, 10, 3));
        int polls = DuePoller.drain(sizes::pop, 10, clock::get, Long.MAX_VALUE);
        assertThat(polls).isEqualTo(4);
        assertThat(sizes).isEmpty();
    }

    @Test
    void onePollWhenNothingOrLittleIsDue() {
        assertThat(DuePoller.drain(() -> 0, 10, clock::get, Long.MAX_VALUE)).isEqualTo(1);
        assertThat(DuePoller.drain(() -> 9, 10, clock::get, Long.MAX_VALUE)).isEqualTo(1);
    }

    @Test
    void stopsAtTheDeadlineEvenIfBatchesStayFull() {
        int polls = DuePoller.drain(() -> {
            clock.addAndGet(10); // each poll takes 10 time units
            return 10;           // endless backlog
        }, 10, clock::get, 50);
        assertThat(polls).isEqualTo(5); // polls ending at 10, 20, 30, 40, 50; at 50 the deadline is reached
    }
}
