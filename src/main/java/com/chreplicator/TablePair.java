package com.chreplicator;

import com.chreplicator.TableInfo.Column;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** How a source table maps onto its destination: the checks made before copying, and the SQL used while copying. */
final class TablePair {

    /** ClickHouse's own column for the partition a row is in. */
    private static final String PARTITION = "_partition_id";

    final TableName name;
    final TableInfo source;
    /** Null until the table has been created. */
    final TableInfo destination;
    final Column insertColumn;
    /** Null if the table has no date/time column that helps ClickHouse to find rows. */
    final Column timeColumn;
    /** Whether a row belongs to the partition of the same name on both servers, or will once the destination is created. */
    final boolean samePartitions;
    final List<String> warnings = new ArrayList<>();
    private final List<Column> copied = new ArrayList<>();
    private final List<Column> compared = new ArrayList<>();
    private final List<String> ttls = new ArrayList<>();

    private TablePair(TableInfo source, TableInfo destination, Column insertColumn, Column timeColumn, boolean sameTimezone) {
        this.name = source.name();
        this.source = source;
        this.destination = destination;
        this.insertColumn = insertColumn;
        this.timeColumn = timeColumn;
        this.samePartitions = sameTimezone && (destination == null || source.partitionKey().equals(destination.partitionKey()));
        this.ttls.addAll(source.deletingTtls());
    }

    /** Reads both definitions and refuses, with an explanation, whatever could not be replicated correctly. */
    static TablePair inspect(ClickHouse sourceServer, ClickHouse destinationServer, Config.Table config) {
        TableName name = TableName.parse(config.name());
        TableInfo source = TableInfo.load(sourceServer, name);
        if (source == null) {
            throw new SetupException("The table does not exist on the source, or the source user may not read it.");
        }
        requireMergeTree(source, "source");
        if (source.aggregatesOnTtl()) {
            throw new SetupException("The table has a TTL with GROUP BY, which is not supported.");
        }
        Column insertColumn = source.column(config.insertTimeColumn());
        if (insertColumn == null || !insertColumn.isDateTime()) {
            throw new SetupException("The table needs a DateTime column that is filled with now() on insert. Set insertTimeColumn to its name; "
                    + config.insertTimeColumn() + (insertColumn == null ? " does not exist." : " has type " + insertColumn.type() + "."));
        }
        Column timeColumn = config.timeColumn() == null ? source.timeColumn() : source.column(config.timeColumn());
        if (config.timeColumn() != null && (timeColumn == null || !timeColumn.isDate() && !timeColumn.isDateTime())) {
            throw new SetupException("timeColumn is set to " + config.timeColumn() + ", which is not a date/time column of this table.");
        }

        TableInfo destination = TableInfo.load(destinationServer, name);
        String sourceZone = sourceServer.query("SELECT timezone()").getFirst().text(0);
        String destinationZone = destinationServer.query("SELECT timezone()").getFirst().text(0);
        var pair = new TablePair(source, destination, insertColumn, timeColumn, sourceZone.equals(destinationZone));
        if (!sourceZone.equals(destinationZone)) {
            pair.warnings.add("The servers use different time zones (" + sourceZone + ", " + destinationZone
                    + "), so partitions and expiry can shift by some hours.");
        }
        pair.mapColumns();
        return pair;
    }

    /** Without a time column, the table can only be handled as a whole and be compared partition by partition. */
    void requireSplittable(long rows, long smallTableRows) {
        if (timeColumn == null && (rows > smallTableRows || !samePartitions)) {
            throw new SetupException("No date/time column was found in the sort key or partition key. Set timeColumn to the one to split the table by.");
        }
    }

    /**
     * Keeps a live table from being replaced because somebody has entered the two servers the wrong way round. A copy is
     * never newer than its original, so the newest row has to be on the source.
     */
    void requireNewerSource(ClickHouse sourceServer, ClickHouse destinationServer) {
        String newest = "SELECT toUnixTimestamp64Micro(toDateTime64(max(" + insertColumn.sql() + "), 6)) FROM " + name.sql()
                + " WHERE " + insertColumn.sql() + " < now64(6)";  // a wrong time in the future says nothing about the age of a table
        if (destinationServer.number(newest) >= sourceServer.query(newest, Map.of("max_threads", "2")).getFirst().number(0)) {
            throw new SetupException("The rows in the destination table are as new as those on the source, or newer. Are source and destination "
                    + "mixed up in application.yml? If they are right, empty the destination table yourself.");
        }
    }

    /** The lowest insert time from the given one on, in microseconds; null if there is none. */
    Long firstInsert(ClickHouse server, long from) {
        var row = server.query("SELECT count(), toUnixTimestamp64Micro(toDateTime64(min(" + insertColumn.sql() + "), 6))"
                + rows(new Slice(null, null, from, null))).getFirst();
        return row.number(0) == 0 ? null : row.number(1);
    }

    private static void requireMergeTree(TableInfo table, String side) {
        if (!table.engine().equals("MergeTree")) {
            throw new SetupException("The " + side + " table uses the engine " + table.engine() + "; only MergeTree is supported.");
        }
    }

    private void mapColumns() {
        if (destination == null) {
            source.columns().stream().filter(Column::isStored).forEach(copied::add);
            return;
        }
        requireMergeTree(destination, "destination");
        for (Column column : requiredColumns()) {
            Column target = destination.column(column.name());
            if (target == null || !target.type().equals(column.type())) {
                throw new SetupException("The destination table must have the column " + column.name() + " with type " + column.type()
                        + (target == null ? "." : ", not " + target.type() + "."));
            }
        }
        for (Column target : destination.columns()) {
            Column column = source.column(target.name());
            if (!target.isStored() || column == null) {
                continue;
            }
            copied.add(column);
            if (column.type().equals(target.type())) {
                compared.add(column);
            } else {
                warnings.add("Column " + column.name() + " is converted from " + column.type() + " to " + target.type() + " and left out of checksums.");
            }
        }
        for (Column column : source.columns()) {
            if (column.isStored() && destination.column(column.name()) == null) {
                warnings.add("Column " + column.name() + " is not copied, because the destination table does not have it.");
            }
        }
        if (!source.ttlClause().equals(destination.ttlClause())) {
            warnings.add("The TTL differs: source \"" + source.ttlClause() + "\", destination \"" + destination.ttlClause() + "\".");
            destination.deletingTtls().stream().filter(ttl -> !ttls.contains(ttl)).forEach(ttls::add);
        }
    }

    /** The columns by which rows are found again in the destination table. */
    private Iterable<Column> requiredColumns() {
        var required = new LinkedHashSet<Column>();
        required.add(insertColumn);
        if (timeColumn != null) {
            required.add(timeColumn);
        }
        for (String ttl : ttls) {
            source.columns().stream().filter(c -> ttl.matches("(?s)(.*\\W)?" + c.name() + "(\\W.*)?")).forEach(required::add);
        }
        return required;
    }

    // ---- SQL ----

    private String columnList() {
        return copied.stream().map(Column::sql).collect(Collectors.joining(", "));
    }

    String select(String rows) {
        return "SELECT " + columnList() + rows + " FORMAT Native";
    }

    String insertInto(String table) {
        return "INSERT INTO " + table + " (" + columnList() + ") FORMAT Native";
    }

    /** FROM and WHERE for the rows of a slice that also meet the other conditions. */
    String rows(Slice slice, String... conditions) {
        String others = Stream.concat(timeConditions(slice).stream(), Stream.of(conditions)).collect(Collectors.joining(" AND "));
        // Reading the insert time first lets ClickHouse skip the other columns wherever nothing matches.
        return " FROM " + name.sql() + " PREWHERE " + Sql.and(insertConditions(slice)) + (others.isEmpty() ? "" : " WHERE " + others);
    }

    /** The same rows as a plain condition. */
    String condition(Slice slice) {
        return Sql.and(Stream.concat(insertConditions(slice).stream(), timeConditions(slice).stream()).toList());
    }

    static String inPartition(String id) {
        return PARTITION + " = " + Sql.string(id);
    }

    static String partitionColumn() {
        return PARTITION;
    }

    private List<String> insertConditions(Slice slice) {
        List<String> conditions = new ArrayList<>();
        if (slice.insertedFrom() != null) {
            conditions.add(insertColumn.sql() + " >= fromUnixTimestamp64Micro(" + slice.insertedFrom() + ")");
        }
        if (slice.insertedTo() != null) {
            conditions.add(insertColumn.sql() + " < fromUnixTimestamp64Micro(" + slice.insertedTo() + ")");
        }
        return slice.hasGap() ? List.of("(" + String.join(" OR ", conditions) + ")") : conditions;
    }

    /** Counts those rows of a slice whose insert time lies in the future. */
    String countFutureRows(Slice slice) {
        return slice.hasGap() ? "countIf(" + insertColumn.sql() + " >= fromUnixTimestamp64Micro(" + slice.insertedFrom() + "))" : "0";
    }

    private List<String> timeConditions(Slice slice) {
        List<String> conditions = new ArrayList<>();
        if (slice.timeFrom() != null) {
            conditions.add(timeColumn.sql() + " >= " + time(slice.timeFrom()));
        }
        if (slice.timeTo() != null) {
            conditions.add(timeColumn.sql() + " < " + time(slice.timeTo()));
        }
        return conditions;
    }

    /** A constant of the time column's own type, so that ClickHouse can use the primary key. */
    private String time(long seconds) {
        String type = timeColumn.type();
        if (type.startsWith("DateTime64")) {
            return "toDateTime64(" + seconds + ", " + type.replaceAll("^DateTime64\\((\\d+).*", "$1") + ")";
        }
        if (timeColumn.isDateTime()) {
            return "toDateTime(" + seconds + ")";
        }
        return "to" + type + "('" + LocalDate.ofEpochDay(Math.floorDiv(seconds, 86400)) + "')";
    }

    /** Start of the interval that a row's time falls into, in seconds. Dates cannot be divided further than a day. */
    String bucket(long seconds) {
        if (timeColumn.isDate()) {
            return "toInt64(" + timeColumn.sql() + ") * 86400";
        }
        return "toInt64(floor(toInt64(" + timeColumn.sql() + ") / " + seconds + ")) * " + seconds;
    }

    long bucketSeconds(long wanted) {
        return timeColumn.isDate() ? 86400 : wanted;
    }

    /**
     * Rows that no TTL can delete before the given time. Only these can be compared: others may already have been
     * removed by one server and not yet by the other.
     */
    String notExpiringBefore(long epochSecond) {
        return Sql.and(ttls.stream().map(ttl -> "(" + ttl + ") > toDateTime(" + epochSecond + ")").toList());
    }

    /** Sum over a hash of every row; does not depend on the order of the rows. */
    String checksum() {
        return "sum(cityHash64(" + compared.stream().map(TablePair::hashable).collect(Collectors.joining(", ")) + "))";
    }

    /** cityHash64 returns NULL as soon as one argument is NULL, which would drop the row from the sum. */
    static String hashable(Column column) {
        String type = column.type();
        String inner = type.startsWith("LowCardinality(") ? unwrap(type) : type;
        if (inner.startsWith("Nullable(")) {
            return "isNull(" + column.sql() + "), ifNull(" + column.sql() + ", defaultValueOfTypeName(" + Sql.string(unwrap(inner)) + "))";
        }
        boolean nested = type.contains("Nullable(") || type.matches("^(Map|Tuple|Nested|Object|JSON|Variant|Dynamic|AggregateFunction).*");
        return nested ? "toString(" + column.sql() + ")" : column.sql();
    }

    private static String unwrap(String type) {
        return type.substring(type.indexOf('(') + 1, type.length() - 1);
    }
}
