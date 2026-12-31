package com.chreplicator;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;

/** Writes to the log and keeps the latest entries for the dashboard. */
@Component
public class EventLog {

    private static final int KEPT = 200;
    private static final Logger LOG = LoggerFactory.getLogger("replicator");

    public record Event(long time, String level, String table, String message) {
    }

    private final Deque<Event> latest = new ArrayDeque<>();

    void info(TableName table, String message, Object... values) {
        String text = message.formatted(values);
        LOG.info("{}{}", prefix(table), text);
        keep("info", table, text);
    }

    void warn(TableName table, String message, Object... values) {
        String text = message.formatted(values);
        LOG.warn("{}{}", prefix(table), text);
        keep("warning", table, text);
    }

    private static String prefix(TableName table) {
        return table == null ? "" : table + ": ";
    }

    private synchronized void keep(String level, TableName table, String message) {
        latest.addFirst(new Event(System.currentTimeMillis(), level, table == null ? "" : table.toString(), message));
        if (latest.size() > KEPT) {
            latest.removeLast();
        }
    }

    /** Newest first. */
    synchronized List<Event> latest() {
        return List.copyOf(latest);
    }
}
