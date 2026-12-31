package com.chreplicator;

import java.util.ArrayList;
import java.util.List;

/** Groups rows into slices of similar size. */
final class Planner {

    /** Number of rows in the interval of event time that starts at this second. */
    record Bucket(long start, long rows) {
    }

    record Part(Slice slice, long rows) {
    }

    private Planner() {
    }

    /**
     * Cuts a slice between buckets, given in time order, whenever enough rows have come together. The parts cover the
     * whole slice without gaps, so a row that no bucket reported is still inside exactly one of them.
     */
    static List<Part> split(Slice slice, List<Bucket> buckets, long rowsPerPart) {
        List<Part> parts = new ArrayList<>();
        Long from = slice.timeFrom();
        long rows = 0;
        for (int i = 0; i < buckets.size(); i++) {
            rows += buckets.get(i).rows();
            boolean last = i == buckets.size() - 1;
            if (last) {
                parts.add(new Part(slice.withTime(from, slice.timeTo()), rows));
            } else if (rows >= rowsPerPart) {
                long to = buckets.get(i + 1).start();
                parts.add(new Part(slice.withTime(from, to), rows));
                from = to;
                rows = 0;
            }
        }
        return parts;
    }

    /** Joins neighbouring buckets of equal width, but covers nothing outside the given buckets. */
    static List<Part> join(Slice slice, List<Bucket> buckets, long width, long rowsPerPart) {
        List<Part> parts = new ArrayList<>();
        for (Bucket bucket : buckets) {
            Part previous = parts.isEmpty() ? null : parts.getLast();
            if (previous != null && previous.slice().timeTo() == bucket.start() && previous.rows() + bucket.rows() <= rowsPerPart) {
                parts.set(parts.size() - 1, new Part(slice.withTime(previous.slice().timeFrom(), bucket.start() + width), previous.rows() + bucket.rows()));
            } else {
                parts.add(new Part(slice.withTime(bucket.start(), bucket.start() + width), bucket.rows()));
            }
        }
        return parts;
    }
}
