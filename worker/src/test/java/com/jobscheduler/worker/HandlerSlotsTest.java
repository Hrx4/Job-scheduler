package com.jobscheduler.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.jobscheduler.common.domain.Priority;
import org.junit.jupiter.api.Test;

class HandlerSlotsTest {

    @Test
    void normalAndLowCannotTakeTheHighReserve() throws InterruptedException {
        HandlerSlots slots = new HandlerSlots(8, 2);
        for (int i = 0; i < 6; i++) {
            assertThat(slots.tryAcquire(i % 2 == 0 ? Priority.NORMAL : Priority.LOW, 0)).isTrue();
        }
        assertThat(slots.tryAcquire(Priority.NORMAL, 0)).as("7th normal").isFalse();
        assertThat(slots.tryAcquire(Priority.LOW, 0)).as("7th low").isFalse();

        assertThat(slots.tryAcquire(Priority.HIGH, 0)).isTrue();
        assertThat(slots.tryAcquire(Priority.HIGH, 0)).isTrue();
        assertThat(slots.tryAcquire(Priority.HIGH, 0)).as("all 8 busy").isFalse();
        assertThat(slots.busy()).isEqualTo(8);
    }

    @Test
    void highMayUseEverySlot() throws InterruptedException {
        HandlerSlots slots = new HandlerSlots(8, 2);
        for (int i = 0; i < 8; i++) {
            assertThat(slots.tryAcquire(Priority.HIGH, 0)).isTrue();
        }
        // HIGH holding the shared slots also blocks NORMAL: the reserve is a floor for HIGH, not a cap.
        assertThat(slots.tryAcquire(Priority.NORMAL, 0)).isFalse();
    }

    @Test
    void releaseFreesTheRightPools() throws InterruptedException {
        HandlerSlots slots = new HandlerSlots(4, 1);
        for (int i = 0; i < 3; i++) {
            assertThat(slots.tryAcquire(Priority.NORMAL, 0)).isTrue();
        }
        assertThat(slots.tryAcquire(Priority.NORMAL, 0)).isFalse();

        slots.release(Priority.NORMAL);
        assertThat(slots.tryAcquire(Priority.NORMAL, 0)).isTrue();
        assertThat(slots.busy()).isEqualTo(3);
    }

    @Test
    void failedNormalAcquireDoesNotLeakTheSharedPermit() throws InterruptedException {
        HandlerSlots slots = new HandlerSlots(2, 1);
        assertThat(slots.tryAcquire(Priority.HIGH, 0)).isTrue();
        assertThat(slots.tryAcquire(Priority.HIGH, 0)).isTrue();   // HIGH holds both slots
        assertThat(slots.tryAcquire(Priority.NORMAL, 0)).isFalse(); // shared permit taken, then given back

        slots.release(Priority.HIGH);
        assertThat(slots.tryAcquire(Priority.NORMAL, 0)).as("shared permit still available").isTrue();
    }

    @Test
    void waitsForASlotToFreeUp() throws InterruptedException {
        HandlerSlots slots = new HandlerSlots(1, 0);
        assertThat(slots.tryAcquire(Priority.NORMAL, 0)).isTrue();
        Thread.ofVirtual().start(() -> {
            try {
                Thread.sleep(50);
            } catch (InterruptedException ignored) {
            }
            slots.release(Priority.NORMAL);
        });
        assertThat(slots.tryAcquire(Priority.NORMAL, 2000)).isTrue();
    }

    @Test
    void rejectsReserveThatLeavesNothingShared() {
        assertThatThrownBy(() -> new HandlerSlots(2, 2)).isInstanceOf(IllegalArgumentException.class);
    }
}
