package com.chreplicator;

import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/** Limits the combined transfer rate of all chunks. */
@Component
public class Throttle {

    private static final long BURST_NANOS = 100_000_000;

    private final AtomicLong totalBytes = new AtomicLong();
    private double bytesPerSecond;
    private long nextFree = System.nanoTime();

    /** Takes effect at once, also for transfers that are already running. 0 means unlimited. */
    synchronized void limit(double megabytesPerSecond) {
        bytesPerSecond = megabytesPerSecond * 1_000_000;
    }

    /** Waits until this many more bytes may be sent. */
    void take(int bytes) {
        totalBytes.addAndGet(bytes);
        long wait;
        synchronized (this) {
            if (bytesPerSecond <= 0) {
                return;
            }
            long now = System.nanoTime();
            nextFree = Math.max(nextFree, now - BURST_NANOS) + (long) (bytes / bytesPerSecond * 1e9);
            wait = nextFree - now;
        }
        if (wait > 0) {
            LockSupport.parkNanos(wait);
        }
    }

    /** Everything sent since the start. */
    long totalBytes() {
        return totalBytes.get();
    }
}
