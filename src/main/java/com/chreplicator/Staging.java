package com.chreplicator;

import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/** A scratch table on the destination, in which rows are verified before readers can see them. */
final class Staging {

    private static final String PREFIX = "staging_";
    /** No name is ever used twice, so a statement that is carried out late cannot hit a newer table. */
    private static final AtomicLong NUMBERS = new AtomicLong(System.currentTimeMillis());
    /** ClickHouse refuses to drop or move more than 50 GB unless told otherwise. */
    static final Map<String, String> ANY_SIZE = Map.of("max_table_size_to_drop", "0", "max_partition_size_to_drop", "0");

    private final ClickHouse destination;
    private final TableName target;
    final String sql;

    Staging(ClickHouse destination, String database, TableName target) {
        this.destination = destination;
        this.target = target;
        this.sql = Sql.id(database) + "." + Sql.id(PREFIX + target.database() + "_" + target.table() + "_" + NUMBERS.incrementAndGet());
        destination.execute("CREATE TABLE " + sql + " AS " + target.sql());
        // Merging here would be wasted work, and would delete expired rows before they have been counted.
        destination.execute("ALTER TABLE " + sql + " MODIFY SETTING max_bytes_to_merge_at_max_space_in_pool = 1, "
                + "max_bytes_to_merge_at_min_space_in_pool = 1, max_number_of_merges_with_ttl_in_pool = 0, "
                + "fsync_after_insert = 1, fsync_part_directory = 1");
    }

    /** Removes what an earlier run left behind, recognized by the long number at the end. */
    static void dropAll(ClickHouse destination, String database) {
        for (var row : destination.query("SELECT name FROM system.tables WHERE database = " + Sql.string(database)
                + " AND match(name, '^" + PREFIX + ".+_[0-9]{13}$')")) {
            drop(destination, Sql.id(database) + "." + Sql.id(row.text(0)));
        }
    }

    void drop() {
        drop(destination, sql);
    }

    /** Waits until the server is done with every statement that uses the table, even if nobody waits for its answer any more. */
    private static void drop(ClickHouse destination, String sql) {
        destination.execute("DROP TABLE IF EXISTS " + sql + " SYNC", ANY_SIZE);
    }

    void clear() {
        destination.execute("TRUNCATE TABLE " + sql, ANY_SIZE);
    }

    /** Hands all rows over to the target table without copying them. */
    void moveToTarget() {
        for (var row : destination.query("SELECT DISTINCT _partition_id FROM " + sql)) {
            destination.execute("ALTER TABLE " + sql + " MOVE PARTITION ID " + Sql.string(row.text(0)) + " TO TABLE " + target.sql(), ANY_SIZE);
        }
    }

    /** Swaps one whole partition of the target table for the one in this table; readers see either the old or the new rows. */
    void replaceInTarget(String partition) {
        destination.execute("ALTER TABLE " + target.sql() + " REPLACE PARTITION ID " + Sql.string(partition) + " FROM " + sql, ANY_SIZE);
    }
}
