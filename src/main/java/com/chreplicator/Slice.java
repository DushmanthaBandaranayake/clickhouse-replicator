package com.chreplicator;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/**
 * A rectangle of rows: a range of event time (seconds, in the table's time column) and a range of insert time
 * (microseconds). Both include their start and exclude their end; null means unbounded.
 */
record Slice(Long timeFrom, Long timeTo, Long insertedFrom, Long insertedTo) {

    private static final DateTimeFormatter FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm").withZone(ZoneOffset.UTC);

    Slice withTime(Long from, Long to) {
        return new Slice(from, to, insertedFrom, insertedTo);
    }

    @Override
    public String toString() {
        return (timeFrom == null ? "the start" : FORMAT.format(Instant.ofEpochSecond(timeFrom)))
                + " to " + (timeTo == null ? "the end" : FORMAT.format(Instant.ofEpochSecond(timeTo))) + " (UTC)";
    }
}
