package com.chreplicator;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

class ThrottleTest {

    /** Four transfers of 2.5 MB each, 16 KB at a time. */
    private static Duration timeForTenMegabytes(Throttle throttle) {
        long start = System.nanoTime();
        try (var transfers = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 4; i++) {
                transfers.submit(() -> {
                    for (int sent = 0; sent < 2_500_000; sent += 16_384) {
                        throttle.take(16_384);
                    }
                });
            }
        }
        return Duration.ofNanos(System.nanoTime() - start);
    }

    @Test
    void allTransfersShareOneLimit() {
        Throttle throttle = new Throttle();
        throttle.limit(20);
        assertThat(timeForTenMegabytes(throttle)).isBetween(Duration.ofMillis(380), Duration.ofMillis(1500));
        assertThat(throttle.totalBytes()).isBetween(10_000_000L, 10_100_000L);
    }

    @Test
    void zeroMeansUnlimited() {
        Throttle throttle = new Throttle();
        throttle.limit(0);
        assertThat(timeForTenMegabytes(throttle)).isLessThan(Duration.ofMillis(200));
        assertThatCode(() -> throttle.take(0)).doesNotThrowAnyException();
    }
}
