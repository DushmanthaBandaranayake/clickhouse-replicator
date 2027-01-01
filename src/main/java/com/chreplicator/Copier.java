package com.chreplicator;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.stream.Stream;

/** Moves rows from the source to the destination, and compares what both of them hold. */
final class Copier {

    /** Rows that may expire within this time are left out of comparisons. */
    private static final Duration EXPIRY_MARGIN = Duration.ofHours(2);
    private static final Executor THREADS = Executors.newVirtualThreadPerTaskExecutor();

    record Sum(long rows, String checksum) {
    }

    /**
     * @param rows      rows on the source
     * @param different groups that the source has but the destination lacks or holds with other rows; with their size
     * @param extraRows rows in groups that are empty on the source
     * @param futureRows rows on the source whose insert time lies in the future
     */
    record Comparison(long rows, Map<String, Long> different, long extraRows, long futureRows) {
    }

    private final ClickHouse source;
    private final ClickHouse destination;
    private final Schedule schedule;

    Copier(ClickHouse source, ClickHouse destination, Schedule schedule) {
        this.source = source;
        this.destination = destination;
        this.schedule = schedule;
    }

    /** Settings that keep a query on the source within the current load profile. */
    Map<String, String> sourceLoad() {
        return Map.of("max_threads", String.valueOf(schedule.active().sourceThreads()));
    }

    /**
     * Fills the staging table with the rows of a slice that meet the condition, and proves that all of them arrived. This
     * leaves aside the rows with an insert time in the future, as more of them may have been added in the meantime. Whether
     * all of those are there is for the next check to tell.
     *
     * @return the number of rows in the staging table
     */
    long copy(TablePair pair, Slice slice, String condition, Staging staging, Transfer transfer) {
        staging.clear();
        source.stream(pair.select(pair.rows(slice, condition)), sourceLoad(), destination, pair.insertInto(staging.sql), Map.of(), transfer);

        String lasting = lasting(pair);
        Slice settled = slice.withoutFutureRows();
        long expected = source.query("SELECT count()" + pair.rows(settled, condition, lasting), sourceLoad()).getFirst().number(0);
        var arrived = destination.query("SELECT countIf(" + pair.condition(settled) + " AND " + lasting + "), count() FROM " + staging.sql).getFirst();
        if (arrived.number(0) != expected) {
            throw new IllegalStateException("The source has %,d of these rows, but %,d arrived.".formatted(expected, arrived.number(0)));
        }
        return arrived.number(1);
    }

    /** Compares rows group by group; by number only, or also by content. */
    Comparison compare(TablePair pair, Slice slice, String group, boolean checksums) {
        String query = "SELECT " + group + " AS group_key, count(), " + (checksums ? pair.checksum() : "0") + ", " + pair.countFutureRows(slice)
                + pair.rows(slice, lasting(pair)) + " GROUP BY group_key";
        var there = CompletableFuture.supplyAsync(() -> sums(destination.query(query)), THREADS);
        List<ClickHouse.Row> groups = source.query(query, sourceLoad());
        Map<String, Sum> onSource = sums(groups);
        Map<String, Sum> onDestination;
        try {
            onDestination = there.join();
        } catch (CompletionException e) {
            throw e.getCause() instanceof RuntimeException cause ? cause : e;
        }
        Map<String, Long> different = new TreeMap<>();
        onSource.forEach((key, sum) -> {
            if (!sum.equals(onDestination.get(key))) {
                different.put(key, sum.rows());
            }
        });
        long extra = onDestination.entrySet().stream().filter(e -> !onSource.containsKey(e.getKey())).mapToLong(e -> e.getValue().rows()).sum();
        long future = groups.stream().mapToLong(row -> row.number(3)).sum();
        return new Comparison(onSource.values().stream().mapToLong(Sum::rows).sum(), different, extra, future);
    }

    /** Start of every interval of this length that has rows on either server. */
    List<Long> intervals(TablePair pair, Slice slice, long seconds) {
        String query = "SELECT DISTINCT " + pair.bucket(seconds) + pair.rows(slice);
        return Stream.concat(source.query(query, sourceLoad()).stream(), destination.query(query).stream())
                .map(row -> row.number(0)).distinct().sorted().toList();
    }

    private static Map<String, Sum> sums(List<ClickHouse.Row> rows) {
        Map<String, Sum> sums = new TreeMap<>();
        rows.forEach(row -> sums.put(row.text(0), new Sum(row.number(1), row.text(2))));
        return sums;
    }

    private static String lasting(TablePair pair) {
        return pair.notExpiringBefore(Instant.now().plus(EXPIRY_MARGIN).getEpochSecond());
    }
}
