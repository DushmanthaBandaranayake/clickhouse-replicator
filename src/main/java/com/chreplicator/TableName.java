package com.chreplicator;

record TableName(String database, String table) {

    static TableName parse(String name) {
        int dot = name == null ? -1 : name.indexOf('.');
        if (dot <= 0 || dot == name.length() - 1) {
            throw new ConfigException("replicator.tables: write each name as database.table, not " + name);
        }
        return new TableName(name.substring(0, dot), name.substring(dot + 1));
    }

    String sql() {
        return Sql.id(database) + "." + Sql.id(table);
    }

    /** Condition selecting this table in system.parts, system.columns or system.mutations. */
    String systemFilter() {
        return "database = " + Sql.string(database) + " AND table = " + Sql.string(table);
    }

    @Override
    public String toString() {
        return database + "." + table;
    }
}
