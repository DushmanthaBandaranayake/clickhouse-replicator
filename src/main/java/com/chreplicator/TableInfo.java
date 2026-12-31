package com.chreplicator;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/** The definition of a table on one server. */
record TableInfo(TableName name, String engine, String partitionKey, String sortingKey, String fullEngine, List<Column> columns) {

    record Column(String name, String type, String defaultKind) {

        /** Whether the column holds data of its own, as opposed to being computed from others. */
        boolean isStored() {
            return defaultKind.isEmpty() || defaultKind.equals("DEFAULT");
        }

        boolean isDate() {
            return type.equals("Date") || type.equals("Date32");
        }

        boolean isDateTime() {
            return type.startsWith("DateTime");
        }

        String sql() {
            return Sql.id(name);
        }
    }

    /** Returns null if the server has no such table. */
    static TableInfo load(ClickHouse server, TableName name) {
        var tables = server.query("SELECT engine, partition_key, sorting_key, engine_full FROM system.tables WHERE database = "
                + Sql.string(name.database()) + " AND name = " + Sql.string(name.table()));
        if (tables.isEmpty()) {
            return null;
        }
        var table = tables.getFirst();
        var columns = server.query("SELECT name, type, default_kind FROM system.columns WHERE " + name.systemFilter() + " ORDER BY position")
                .stream().map(row -> new Column(row.text(0), row.text(1), row.text(2))).toList();
        return new TableInfo(name, table.text(0), table.text(1), table.text(2), table.text(3), columns);
    }

    /** Returns null if there is no such column. */
    Column column(String columnName) {
        return columns.stream().filter(c -> c.name().equals(columnName)).findFirst().orElse(null);
    }

    /** The TTL clause as ClickHouse prints it, or an empty string. */
    String ttlClause() {
        int start = Sql.findKeyword(fullEngine, Set.of("TTL"));
        if (start < 0) {
            return "";
        }
        String rest = fullEngine.substring(start + 3);
        int end = Sql.findKeyword(rest, Set.of("SETTINGS"));
        return (end < 0 ? rest : rest.substring(0, end)).strip();
    }

    /** The expressions after which rows are deleted. TTLs that only move or recompress data are left out. */
    List<String> deletingTtls() {
        List<String> expressions = new ArrayList<>();
        for (String element : Sql.splitList(ttlClause())) {
            int action = Sql.findKeyword(element, Set.of("DELETE", "WHERE", "TO", "RECOMPRESS", "GROUP"));
            if (action < 0 || element.startsWith("DELETE", action) || element.startsWith("WHERE", action)) {
                expressions.add(action < 0 ? element : element.substring(0, action).strip());
            }
        }
        return expressions;
    }

    boolean aggregatesOnTtl() {
        return Sql.findKeyword(ttlClause(), Set.of("GROUP")) >= 0;
    }

    /**
     * The date/time column by which ClickHouse can find rows without reading the whole table: the first one in the
     * sort key, else the first one in the partition key, else null.
     */
    Column timeColumn() {
        for (String key : List.of(sortingKey, partitionKey)) {
            for (String element : Sql.splitList(key)) {
                for (Column column : columns) {
                    boolean mentioned = element.matches("(?s)(.*\\W)?" + java.util.regex.Pattern.quote(column.name()) + "(\\W.*)?");
                    if (mentioned && (column.isDate() || column.isDateTime())) {
                        return column;
                    }
                }
            }
        }
        return null;
    }
}
