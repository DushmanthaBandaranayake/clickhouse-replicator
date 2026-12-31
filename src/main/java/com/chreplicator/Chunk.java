package com.chreplicator;

/** A slice of one table that is copied, verified and published as a unit. */
final class Chunk {

    /** In the order in which they are copied. */
    enum Kind {
        LIVE("new rows"), REPAIR("differing rows"), INITIAL("old rows");

        private final String description;

        Kind(String description) {
            this.description = description;
        }
    }

    /** PUBLISHING means that some of its rows may already be in the destination table. */
    enum Status { PENDING, PUBLISHING, DONE }

    final long batch;
    final int number;
    final Kind kind;
    final Slice slice;
    final long plannedRows;

    volatile Status status;
    volatile long rows;
    volatile long bytes;

    // How the current process is getting on with it; not stored.
    volatile Transfer transfer;
    volatile String step;
    volatile int failures;
    volatile long retryAt;
    volatile String error;

    Chunk(long batch, int number, Kind kind, Slice slice, long plannedRows, Status status) {
        this.batch = batch;
        this.number = number;
        this.kind = kind;
        this.slice = slice;
        this.plannedRows = plannedRows;
        this.status = status;
    }

    /** For people, such as "old rows from 2026-12-08 12:20 to 2026-12-08 13:12 UTC". */
    String describe() {
        return kind.description + (slice.timeFrom() == null && slice.timeTo() == null ? "" : " from " + slice);
    }

    boolean isRunning() {
        return transfer != null;
    }
}
