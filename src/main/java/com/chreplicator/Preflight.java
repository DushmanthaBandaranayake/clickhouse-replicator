package com.chreplicator;

import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;

/** Implements --check: reports what a run would do, and what would stop it, without changing anything. */
@Component
class Preflight {

    private final Config config;
    private final Servers servers;

    Preflight(Config config, Servers servers) {
        this.config = config;
        this.servers = servers;
    }

    /** Returns whether every table can be replicated. */
    boolean run() {
        System.out.println();
        try {
            servers.requireDifferent();
        } catch (RuntimeException e) {
            System.out.println("FAILED  " + e.getMessage());
            return false;
        }
        System.out.println("Source " + version(servers.source) + ", destination " + version(servers.destination));
        boolean ok = true;
        for (Config.Table table : config.tables()) {
            List<String> notes = new ArrayList<>();
            boolean usable = inspect(table, notes);
            ok &= usable;
            System.out.println();
            System.out.println((usable ? "OK      " : "FAILED  ") + table.name());
            notes.forEach(note -> System.out.println("        " + note));
        }
        System.out.println();
        return ok;
    }

    private static String version(ClickHouse server) {
        return server.query("SELECT version()").getFirst().text(0);
    }

    private boolean inspect(Config.Table table, List<String> notes) {
        try {
            TablePair pair = TablePair.inspect(servers.source, servers.destination, table);
            long rows = servers.source.number("SELECT sum(rows) FROM system.parts WHERE active AND " + pair.name.systemFilter());
            servers.source.number("SELECT count() FROM system.mutations WHERE " + pair.name.systemFilter());
            notes.add("%,d rows on the source; new rows are found by %s, chunks are cut by %s".formatted(rows, pair.insertColumn.name(),
                    pair.timeColumn == null ? "nothing (one single chunk)" : pair.timeColumn.name()));
            notes.addAll(pair.warnings);
            pair.requireSplittable(rows, config.smallTableRows());
            if (pair.destination == null) {
                notes.add("The destination table will be created.");
                return true;
            }
            long existing = servers.destination.number("SELECT count() FROM " + pair.name.sql());
            Ledger.History history = history(pair.name);
            if (history != null && history.copiedUpTo() != null) {
                notes.add("The destination table holds %,d rows; copying will be resumed.".formatted(existing));
            } else if (existing == 0) {
                notes.add("The destination table exists and is empty.");
            } else if (table.overwriteExisting()) {
                if (history == null || history.checks().isEmpty()) {
                    pair.requireNewerSource(servers.source, servers.destination);
                }
                notes.add("The %,d rows in the destination table will be replaced on the first run, and kept in another table (overwriteExisting).".formatted(existing));
            } else {
                notes.add("The destination table already holds %,d rows. Set overwriteExisting: true to replace them.".formatted(existing));
                return false;
            }
            return true;
        } catch (RuntimeException e) {
            notes.add(e.getMessage());
            return false;
        }
    }

    /** Returns null if the replicator has never run with this destination. */
    private Ledger.History history(TableName name) {
        String database = config.stateDatabase();
        boolean exists = servers.destination.number("SELECT count() FROM system.tables WHERE database = " + Sql.string(database) + " AND name = 'chunks'") > 0;
        return exists ? new Ledger(servers.destination, database).load(name) : null;
    }
}
