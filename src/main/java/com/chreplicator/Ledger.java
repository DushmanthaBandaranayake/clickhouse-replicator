package com.chreplicator;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Remembers, in a database on the destination, what has been planned and copied. This is what lets the replicator
 * continue where it stopped.
 */
class Ledger {

    /** Survives a power failure: a chunk must never be published without its PUBLISHING mark having reached the disk. */
    private static final String DURABLE = "SETTINGS fsync_after_insert = 1, fsync_part_directory = 1";

    /** @param lastUpdate the newest finished update of the source table that this comparison has covered */
    record Check(String kind, long finishedAt, long lastUpdate, long rows, long different, long unresolved, long extraRows) {
        Check resolved() {
            return new Check(kind, finishedAt, lastUpdate, rows, different, 0, extraRows);
        }
    }

    /** @param copiedUpTo end of the insert time range planned so far, in microseconds; null if nothing was planned yet */
    record History(Long copiedUpTo, List<Chunk> unfinished, long initialPlanned, long initialPlannedDone, long rowsCopied, List<Check> checks) {
    }

    private final ClickHouse destination;
    private final String database;
    private long lastVersion;

    Ledger(ClickHouse destination, String database) {
        this.destination = destination;
        this.database = database;
    }

    static List<String> createStatements(String database) {
        String db = Sql.id(database);
        return List.of(
                "CREATE DATABASE IF NOT EXISTS " + db,
                "CREATE TABLE IF NOT EXISTS " + db + ".chunks ("
                        + "table String, batch UInt64, number UInt32, kind LowCardinality(String), "
                        + "time_from Nullable(Int64) COMMENT 'seconds', time_to Nullable(Int64) COMMENT 'seconds', "
                        + "inserted_from Nullable(Int64) COMMENT 'microseconds', inserted_to Int64 COMMENT 'microseconds', "
                        + "planned_rows UInt64, status LowCardinality(String), rows UInt64, bytes UInt64, "
                        + "version UInt64, updated DateTime DEFAULT now()"
                        + ") ENGINE = ReplacingMergeTree(version) ORDER BY (table, batch, number) " + DURABLE,
                "CREATE TABLE IF NOT EXISTS " + db + ".checks ("
                        + "table String, kind LowCardinality(String), finished DateTime DEFAULT now(), last_update UInt64, "
                        + "rows UInt64, different UInt64, unresolved UInt64, extra_rows UInt64"
                        + ") ENGINE = MergeTree ORDER BY (table, finished) " + DURABLE);
    }

    void open() {
        createStatements(database).forEach(destination::execute);
        long stored = destination.number("SELECT max(version) FROM " + chunks());
        synchronized (this) {
            lastVersion = Math.max(lastVersion, stored);
        }
    }

    /** Always increases, even if the clock is set back. */
    synchronized long nextVersion() {
        lastVersion = Math.max(lastVersion + 1, System.currentTimeMillis() * 1000);
        return lastVersion;
    }

    History load(TableName table) {
        String ofTable = " FROM " + chunks() + " FINAL WHERE table = " + Sql.string(table.toString());
        var totals = destination.query("SELECT count(), max(inserted_to), sumIf(planned_rows, kind = 'INITIAL'), "
                + "sumIf(planned_rows, kind = 'INITIAL' AND status = 'DONE'), sumIf(rows, kind != 'REPAIR' AND status = 'DONE')" + ofTable).getFirst();
        List<Chunk> unfinished = destination.query("SELECT batch, number, kind, time_from, time_to, inserted_from, inserted_to, planned_rows, status"
                        + ofTable + " AND status != 'DONE' ORDER BY batch, number").stream()
                .map(row -> new Chunk(row.number(0), (int) row.number(1), Chunk.Kind.valueOf(row.text(2)),
                        new Slice(row.numberOrNull(3), row.numberOrNull(4), row.numberOrNull(5), row.number(6)),
                        row.number(7), Chunk.Status.valueOf(row.text(8))))
                .toList();
        String checksOfTable = Sql.id(database) + ".checks WHERE table = " + Sql.string(table.toString());
        // If the table was copied again from the start, the checks before that say nothing about its present rows.
        List<Check> checks = destination.query("SELECT kind, toUnixTimestamp(finished), last_update, rows, different, unresolved, extra_rows FROM "
                        + checksOfTable + " AND finished >= (SELECT max(finished) FROM " + checksOfTable + " AND kind = 'START')"
                        + " ORDER BY finished, last_update").stream()
                .map(row -> new Check(row.text(0), row.number(1), row.number(2), row.number(3), row.number(4), row.number(5), row.number(6)))
                .toList();
        return new History(totals.number(0) == 0 ? null : totals.number(1), new ArrayList<>(unfinished),
                totals.number(2), totals.number(3), totals.number(4), new ArrayList<>(checks));
    }

    /** Stores these chunks as one insert, so that after a crash either all of a plan exists or none of it. */
    void savePlan(TableName table, List<Chunk> chunks) {
        save(table, chunks, null);
    }

    private void save(TableName table, List<Chunk> chunks, Chunk.Status status) {
        long version = nextVersion();
        destination.execute("INSERT INTO " + chunks() + " (table, batch, number, kind, time_from, time_to, inserted_from, inserted_to, "
                + "planned_rows, status, rows, bytes, version) VALUES " + chunks.stream()
                .map(c -> "(" + Sql.string(table.toString()) + "," + c.batch + "," + c.number + ",'" + c.kind + "'," + c.slice.timeFrom() + ","
                        + c.slice.timeTo() + "," + c.slice.insertedFrom() + "," + c.slice.insertedTo() + "," + c.plannedRows + ",'"
                        + (status == null ? c.status : status) + "'," + c.rows + "," + c.bytes + "," + version + ")")
                .collect(Collectors.joining(",")));
    }

    void save(TableName table, Chunk chunk) {
        save(table, List.of(chunk), chunk.status);
    }

    /** Kept apart from the chunk's own status, which must not say DONE until this has been stored. */
    void saveDone(TableName table, Chunk chunk) {
        save(table, List.of(chunk), Chunk.Status.DONE);
    }

    void save(TableName table, Check check) {
        destination.execute("INSERT INTO " + Sql.id(database) + ".checks (table, kind, finished, last_update, rows, different, unresolved, extra_rows) VALUES ("
                + Sql.string(table.toString()) + ",'" + check.kind() + "'," + check.finishedAt() + "," + check.lastUpdate() + ","
                + check.rows() + "," + check.different() + "," + check.unresolved() + "," + check.extraRows() + ")");
    }

    private String chunks() {
        return Sql.id(database) + ".chunks";
    }
}
