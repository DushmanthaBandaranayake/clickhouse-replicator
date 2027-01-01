package com.chreplicator;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/**
 * A rectangle of rows: a range of event time (seconds, in the table's time column) and a range of insert time
 * (microseconds). Both include their start and exclude their end; null means unbounded.
 *
 * <p>If insertedFrom lies after insertedTo, the slice has a gap: it holds the rows inserted before insertedTo, and those
 * from insertedFrom on, whose insert time is wrong because it lies in the future.
 */
record Slice(Long timeFrom, Long timeTo, Long insertedFrom, Long insertedTo) {

    private static final DateTimeFormatter FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm").withZone(ZoneOffset.UTC);

    Slice withTime(Long from, Long to) {
        return new Slice(from, to, insertedFrom, insertedTo);
    }

    Slice withFutureRows(long insertedFrom) {
        return new Slice(timeFrom, timeTo, insertedFrom, insertedTo);
    }

    Slice withoutFutureRows() {
        return hasGap() ? new Slice(timeFrom, timeTo, null, insertedTo) : this;
    }

    boolean hasGap() {
        return insertedFrom != null && insertedTo != null && insertedFrom > insertedTo;
    }

    @Override
    public String toString() {
        return (timeFrom == null ? "the start" : FORMAT.format(Instant.ofEpochSecond(timeFrom)))
                + " to " + (timeTo == null ? "the end" : FORMAT.format(Instant.ofEpochSecond(timeTo))) + " (UTC)";
    }
}
