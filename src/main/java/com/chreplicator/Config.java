package com.chreplicator;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.boot.convert.DurationUnit;

import java.net.URI;
import java.time.Duration;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;

/**
 * Everything under "replicator:" in application.yml. Unknown settings are refused, because a misspelled one could be a
 * limit for the load on the source. For the same reason, a duration without a unit counts as minutes, not milliseconds.
 */
@ConfigurationProperties(prefix = "replicator", ignoreUnknownFields = false)
public record Config(
        Server source,
        Server destination,
        @DefaultValue("replicator") String stateDatabase,
        List<Table> tables,
        @DefaultValue("15m") @DurationUnit(ChronoUnit.MINUTES) Duration safetyLag,
        @DefaultValue("12h") @DurationUnit(ChronoUnit.MINUTES) Duration maxLag,
        @DefaultValue("5000000") long chunkRows,
        @DefaultValue("20000000") long smallTableRows,
        @DefaultValue("300") int maxPartsPerPartition,
        @DefaultValue("6h") @DurationUnit(ChronoUnit.MINUTES) Duration countCheckEvery,
        @DefaultValue("6d") @DurationUnit(ChronoUnit.MINUTES) Duration fullCheckEvery,
        @DefaultValue("UTC") ZoneId timezone,
        Map<String, Profile> profiles,
        List<Rule> schedule,
        String defaultProfile,
        @DefaultValue Map<String, String> sourceSettings,
        @DefaultValue Map<String, String> destinationSettings) {

    /** Used if application.yml has no schedule. It is not in the default application.yml, because Spring would mix up both lists. */
    private static final List<Rule> DEFAULT_SCHEDULE = List.of(
            // The forex market closes and opens at 17:00 in New York: at 05:00 or 06:00 in Singapore, depending on daylight saving.
            new Rule("weekend", "MON-SUN", "SAT 06:00", "MON 05:00"),
            new Rule("peak", "MON-FRI", "08:00", "20:00"));

    public Config {
        checkAddress("source.url", source);
        checkAddress("destination.url", destination);
        require(tables != null && !tables.isEmpty(), "tables is empty");
        require(tables.stream().map(Table::name).distinct().count() == tables.size(), "tables lists a table twice");
        require(stateDatabase.matches("\\w+"), "stateDatabase may only contain letters, digits and underscores");
        require(chunkRows > 0, "chunkRows must be positive");
        require(profiles != null && !profiles.isEmpty(), "profiles is empty");
        require(defaultProfile != null && profiles.containsKey(defaultProfile),
                "defaultProfile must name one of the profiles " + (profiles == null ? "" : profiles.keySet()));
        schedule = schedule == null ? DEFAULT_SCHEDULE : schedule;
        for (Rule rule : schedule) {
            require(profiles.containsKey(rule.profile()), "schedule uses an unknown profile: " + rule.profile());
            require(rule.from() != null && rule.to() != null, "schedule: every rule needs from and to");
        }
    }

    private static void require(boolean ok, String message) {
        if (!ok) {
            throw new ConfigException("replicator." + message);
        }
    }

    private static void checkAddress(String setting, Server server) {
        require(server != null && server.url() != null, setting + " is missing");
        boolean valid;
        try {
            URI address = URI.create(server.url());
            valid = address.getHost() != null && List.of("http", "https").contains(address.getScheme()) && address.getQuery() == null;
        } catch (IllegalArgumentException e) {
            valid = false;
        }
        require(valid, setting + " must look like http://10.0.0.5:8123, but is " + server.url()
                + " (a host name with an underscore does not work, use the IP address then)");
    }

    public record Server(String url, @DefaultValue("default") String user, @DefaultValue("") String password) {
        @Override
        public String toString() {
            return user + "@" + url;
        }
    }

    /**
     * @param insertTimeColumn  the column the source fills with now() on insert
     * @param timeColumn        the date/time column used to split the table into chunks; found from the sort key if unset
     * @param overwriteExisting allows the first run to replace rows that are already in the destination table; they are kept in another one
     */
    public record Table(
            String name,
            @DefaultValue("__insertTime") String insertTimeColumn,
            String timeColumn,
            @DefaultValue("false") boolean overwriteExisting) {

        public Table {
            TableName.parse(name);
        }
    }

    /**
     * How hard the replicator may work.
     *
     * @param parallelChunks how many chunks are copied at once, over all tables
     * @param sourceThreads  max_threads of each query on the source
     * @param maxMBps        limit on the total transfer rate; 0 means unlimited
     * @param backfill       whether the initial copy of old data may run
     * @param syncEvery      how often newly inserted rows are picked up; 0 stops this
     * @param checks         which comparisons with the source may start
     */
    public record Profile(
            @DefaultValue("1") int parallelChunks,
            @DefaultValue("2") int sourceThreads,
            @DefaultValue("0") double maxMBps,
            @DefaultValue("true") boolean backfill,
            @DefaultValue("15m") @DurationUnit(ChronoUnit.MINUTES) Duration syncEvery,
            @DefaultValue("COUNTS") Checks checks) {

        public Profile {
            require(parallelChunks > 0, "profiles: parallelChunks must be at least 1");
            require(sourceThreads > 0, "profiles: sourceThreads must be at least 1");
            require(maxMBps >= 0, "profiles: maxMBps must not be negative");
        }
    }

    public enum Checks { NONE, COUNTS, FULL }

    /** See {@link Schedule} for the accepted forms. */
    public record Rule(String profile, @DefaultValue("MON-SUN") String days, String from, String to) {
    }
}
