package com.chreplicator;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

/** One running copy: its progress, its share of the rate limit, and the way to cancel it. */
final class Transfer {

    private final Throttle throttle;
    private final AtomicLong bytes = new AtomicLong();
    private final long started = System.nanoTime();
    private volatile long lastProgress = started;
    private volatile boolean cancelled;
    private volatile InputStream input;

    Transfer(Throttle throttle) {
        this.throttle = throttle;
    }

    long bytes() {
        return bytes.get();
    }

    double seconds() {
        return (System.nanoTime() - started) / 1e9;
    }

    boolean stalledFor(Duration limit) {
        return System.nanoTime() - lastProgress > limit.toNanos();
    }

    boolean isCancelled() {
        return cancelled;
    }

    void cancel() {
        cancelled = true;
        InputStream open = input;
        if (open != null) {
            try {
                open.close();
            } catch (IOException ignored) {
                // it is being abandoned anyway
            }
        }
    }

    /** Remembers the stream so that cancel() can unblock a read that is waiting on it. */
    void opened(InputStream stream) throws IOException {
        input = stream;
        if (cancelled) {
            stream.close();
            throw new IOException("cancelled");
        }
    }

    InputStream meter(InputStream stream) {
        return new FilterInputStream(stream) {
            @Override
            public int read() throws IOException {
                byte[] one = new byte[1];
                return read(one, 0, 1) < 0 ? -1 : one[0] & 0xff;
            }

            @Override
            public int read(byte[] buffer, int offset, int length) throws IOException {
                if (cancelled) {
                    throw new IOException("cancelled");
                }
                int read = super.read(buffer, offset, length);
                if (read > 0) {
                    throttle.take(read);
                    bytes.addAndGet(read);
                }
                lastProgress = System.nanoTime();
                return read;
            }
        };
    }
}
