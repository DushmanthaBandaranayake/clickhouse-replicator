package com.chreplicator;

import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;

/** The two ClickHouse servers, with the settings that the replicator depends on. */
@Component
public class Servers {

    final ClickHouse source;
    final ClickHouse destination;

    public Servers(Config config) {
        Map<String, String> sourceSettings = merge(Map.of(
                "max_query_size", "50000000",
                "max_execution_time", "0"), config.sourceSettings());
        // With this, ClickHouse refuses to insert, change or delete anything, whatever the user's rights are. It is set
        // last, so that the configuration cannot switch it off.
        sourceSettings.put("readonly", "2");
        source = new ClickHouse("source", config.source(), sourceSettings);
        destination = new ClickHouse("destination", config.destination(), merge(Map.of(
                "max_query_size", "50000000",
                "max_execution_time", "0",
                "async_insert", "0",
                "max_partitions_per_insert_block", "0",
                "min_insert_block_size_rows", "10000000",
                "min_insert_block_size_bytes", "536870912",
                // The source has these definitions already, so the destination should not question them.
                "allow_suspicious_low_cardinality_types", "1",
                "allow_suspicious_codecs", "1",
                "allow_suspicious_indices", "1",
                "allow_suspicious_ttl_expressions", "1"), config.destinationSettings()));
    }

    private static Map<String, String> merge(Map<String, String> defaults, Map<String, String> configured) {
        var all = new LinkedHashMap<>(defaults);
        all.putAll(configured);
        return all;
    }

    /** Fails soon unless both servers answer. */
    void ping() {
        source.ping();
        destination.ping();
    }

    /** Guards against replicating a server onto itself, which would delete the source's data. */
    void requireDifferent() {
        String sql = "SELECT serverUUID()";
        if (source.query(sql).getFirst().text(0).equals(destination.query(sql).getFirst().text(0))) {
            throw new SetupException("The source and the destination are the same server.");
        }
    }
}
