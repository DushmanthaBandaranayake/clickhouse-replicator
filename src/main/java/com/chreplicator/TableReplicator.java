package com.chreplicator;

import com.chreplicator.Chunk.Kind;
import com.chreplicator.Chunk.Status;
import com.chreplicator.Config.Checks;
import com.chreplicator.Config.Profile;
import com.chreplicator.Copier.Comparison;
import com.chreplicator.Planner.Bucket;
import com.chreplicator.Planner.Part;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.stream.Collectors;

/**
 * Keeps one destination table in step with its source.
 *
 * <p>Every source row belongs to exactly one chunk. The first plan covers all rows inserted before a cut-off, and each
 * later one covers the rows inserted between the previous cut-off and a new one. A chunk goes to a staging table, is
 * counted there, and is then moved into the destination table. If that last step is interrupted, the chunk's rows are
 * removed from the destination and the chunk is copied again. Rows whose insert time is wrong are not in any later plan;
 * a check finds them.
 */
final class TableReplicator {

    private static final long HOUR = 3600;
    private static final long DAY = 24 * HOUR;
    /** The clock may have been set back a little since a part was written. */
    private static final long CLOCK_MARGIN_SECONDS = 60;
    /** An insert time that lies further ahead than this is wrong: no clock or time zone is that far off. In microseconds. */
    private static final long FUTURE = DAY * 1_000_000;
    private static final DateTimeFormatter SUFFIX = DateTimeFormatter.ofPattern("yyyyMMddHHmmss").withZone(ZoneOffset.UTC);
    private static final String UPDATE_NUMBER = "toUInt64OrZero(extract(mutation_id, '[0-9]+'))";

    final TableName name;
    private final Config config;
    private final Config.Table table;
    private final Schedule schedule;
    private final ClickHouse source;
    private final ClickHouse destination;
    private final Ledger ledger;
    private final EventLog events;
    private final Throttle throttle;
    private final Copier copier;
    private final Deque<Staging> idleStaging = new ConcurrentLinkedDeque<>();
    /** Used by attempts that failed. The server may still be writing into them, or moving rows out of them. */
    private final Deque<Staging> unsettledStaging = new ConcurrentLinkedDeque<>();
    private final Lock settling = new ReentrantLock();
    /**
     * Held while rows are moved into the destination table. ClickHouse cannot do this twice at a time if parts have the
     * same name. Comparing and swapping whole partitions holds it, too, so that no chunk arrives in between and is lost.
     */
    private final Lock publishing = new ReentrantLock();

    private volatile TablePair pair;
    private volatile boolean ready;
    private volatile String problem;
    private volatile boolean blocked;
    private volatile long retryAt;
    private volatile long lastSync;
    private volatile long syncRetryAt;
    /** Failures of preparing or synchronizing in a row. */
    private volatile int failures;
    private volatile long sourceRows;
    private volatile Checks requestedCheck;
    private volatile boolean checking;
    private volatile long checkRetryAt;
    private volatile int checkFailures;
    /** Rows on the source whose insert time lies in the future, as counted by the last check of this run. */
    private volatile long futureRows;
    /**
     * Rows dated in the future are copied ahead of their time, and must not be copied a second time when it comes. None of
     * those on the destination has an insert time between the end of the last plan and this one. Zero if that is not known.
     */
    private volatile long nothingAheadUntil;
    /** A plan that may or may not have reached the ledger. It is saved again, as a new one would cover the same rows twice. */
    private volatile List<Chunk> unsavedPlan;

    // Guarded by this
    private final List<Chunk> open = new ArrayList<>();
    private final List<Ledger.Check> checks = new ArrayList<>();
    /** The latest update on the source that the last sync found. */
    private long latestUpdate;
    /** False once a comparison of contents has begun after that, as this looks for the latest update itself. */
    private boolean latestUpdateIsNews;
    private long copiedUpTo;
    private long rowsCopied;
    private long initialRows;
    private long initialRowsDone;

    TableReplicator(Config config, Config.Table table, Schedule schedule, ClickHouse source, ClickHouse destination,
                    Ledger ledger, EventLog events, Throttle throttle) {
        this.name = TableName.parse(table.name());
        this.config = config;
        this.table = table;
        this.schedule = schedule;
        this.source = source;
        this.destination = destination;
        this.ledger = ledger;
        this.events = events;
        this.throttle = throttle;
        this.copier = new Copier(source, destination, schedule);
    }

    // ---- Starting ----

    boolean isReady() {
        return ready;
    }

    boolean mayRetry() {
        return System.currentTimeMillis() >= retryAt;
    }

    /** Checks both tables, creates the destination if needed, and picks up where the last run stopped. */
    void prepare() {
        TablePair found = TablePair.inspect(source, destination, table);
        sourceRows = countSourceRows();
        found.requireSplittable(sourceRows, config.smallTableRows());
        Ledger.History history = ledger.load(name);
        boolean firstRun = history.copiedUpTo() == null;
        if (found.destination == null) {
            if (!firstRun) {
                throw new SetupException("The destination table is gone, although rows were copied to it before. Restore it, or start over with: "
                        + "ALTER TABLE " + config.stateDatabase() + ".chunks DELETE WHERE table = '" + name + "'");
            }
            createDestination();
            found = TablePair.inspect(source, destination, table);
        } else if (firstRun) {
            makeRoom(found, !history.checks().isEmpty());
        }
        pair = found;
        pair.warnings.forEach(warning -> events.warn(name, "%s", warning));
        if (!firstRun) {
            unsavedPlan = null;
        } else {
            ledger.save(name, new Ledger.Check("START", Instant.now().getEpochSecond(), readLatestUpdate(), 0, 0, 0, 0));
            plan(Kind.INITIAL, null, cutOff());
            history = ledger.load(name);
        }
        int chunksLeft = history.unfinished().size();
        synchronized (this) {
            open.clear();
            open.addAll(history.unfinished());
            checks.clear();
            checks.addAll(history.checks());
            copiedUpTo = history.copiedUpTo();
            rowsCopied = history.rowsCopied();
            initialRows = history.initialPlanned();
            initialRowsDone = history.initialPlannedDone();
        }
        problem = null;
        blocked = false;
        failures = 0;
        if (firstRun) {
            events.info(name, "Initial copy planned: %,d rows, chunks: %,d", history.initialPlanned(), chunksLeft);
        } else {
            events.info(name, "Resuming: %,d rows copied so far, %,d chunks left", history.rowsCopied(), chunksLeft);
        }
        ready = true;
    }

    private void createDestination() {
        String definition = source.query("SHOW CREATE TABLE " + name.sql()).getFirst().text(0);
        destination.execute("CREATE DATABASE IF NOT EXISTS " + Sql.id(name.database()));
        destination.execute(definition);
        events.info(name, "Created the destination table with the definition of the source");
    }

    /** Rows that are in the way are never deleted, but kept in another table. */
    private void makeRoom(TablePair found, boolean filledByReplicator) {
        long rows = destination.number("SELECT count() FROM " + name.sql());
        if (rows == 0) {
            return;
        }
        if (!table.overwriteExisting()) {
            throw new SetupException("The destination table already holds %,d rows. Set overwriteExisting: true for this table to replace them.".formatted(rows));
        }
        if (!filledByReplicator) {
            found.requireNewerSource(source, destination);
        }
        var kept = new TableName(name.database(), name.table() + "_replaced_" + SUFFIX.format(Instant.now()));
        destination.execute("CREATE TABLE " + kept.sql() + " AS " + name.sql());
        destination.execute("EXCHANGE TABLES " + kept.sql() + " AND " + name.sql());
        events.warn(name, "The destination table held %,d rows. They are now in %s. Drop that table when you no longer need it.", rows, kept);
    }

    void setupFailed(Throwable e) {
        blocked = e instanceof SetupException;
        retryAt = System.currentTimeMillis() + (blocked ? 60 : retryDelay(++failures)) * 1000;
        report(e);
    }

    /** In seconds: 5, 10, 20 and so on, up to 300. */
    private static long retryDelay(int failures) {
        return Math.min(300, 5L << Math.min(failures - 1, 6));
    }

    private void report(Throwable e) {
        String message = e.getMessage() == null ? e.toString() : e.getMessage();
        if (!message.equals(problem)) {
            events.warn(name, "%s", message);
        }
        problem = message;
    }

    // ---- Planning ----

    /** Rows inserted after this are left for the next time, as inserts that began earlier may still be running. */
    private long cutOff() {
        return sourceClock() - config.safetyLag().toNanos() / 1000;
    }

    private long sourceClock() {
        return source.number("SELECT toUnixTimestamp64Micro(now64(6))");
    }

    /**
     * Adds the rows whose insert time lies in the future, for example in the year 2200. New rows are found by their insert
     * time, so these would be missing until that day. Correct rows must never be among them, so the limit moves on with
     * the clock and is not saved with a chunk.
     */
    private Slice withFutureRows(Slice slice) {
        return slice.insertedFrom() == null ? slice.withFutureRows(sourceClock() + FUTURE) : slice;
    }

    /** Looks for rows on the destination that are dated after everything copied so far. Reads one column, about twice a day. */
    private long findNothingAheadUntil(long copied) {
        // Rows that are copied ahead from now on are dated later than this, even if their chunk was begun hours ago.
        long later = sourceClock() + FUTURE / 2;
        Long first = pair.firstInsert(destination, copied);
        return first == null ? later : Math.min(first, later);
    }

    /** Whether the destination already has rows of a chunk of new rows, because they were dated in the future. */
    private boolean copiedAhead(Chunk chunk) {
        return chunk.kind == Kind.LIVE && chunk.slice.insertedTo() > nothingAheadUntil && isOnDestination(chunk.slice);
    }

    private void plan(Kind kind, Long insertedFrom, long insertedTo) {
        if (unsavedPlan == null) {
            unsavedPlan = split(kind, new Slice(null, null, insertedFrom, insertedTo));
        }
        List<Chunk> chunks = unsavedPlan;
        ledger.savePlan(name, chunks);
        unsavedPlan = null;
        synchronized (this) {
            copiedUpTo = chunks.getFirst().slice.insertedTo();
            chunks.stream().filter(chunk -> chunk.status != Status.DONE).forEach(open::add);
        }
    }

    private List<Chunk> split(Kind kind, Slice slice) {
        String group = pair.timeColumn == null ? "0" : pair.bucket(60);
        List<Bucket> buckets = source.query("SELECT " + group + " AS start, count()" + pair.rows(withFutureRows(slice), skipOldParts(slice))
                        + " GROUP BY start ORDER BY start", copier.sourceLoad()).stream()
                .map(row -> new Bucket(row.number(0), row.number(1))).toList();
        long batch = ledger.nextVersion();
        List<Chunk> chunks = new ArrayList<>();
        for (Part part : Planner.split(slice, buckets, pair.timeColumn == null ? Long.MAX_VALUE : config.chunkRows())) {
            chunks.add(new Chunk(batch, chunks.size(), kind, part.slice(), part.rows(), Status.PENDING));
        }
        if (chunks.isEmpty()) {
            chunks.add(new Chunk(batch, 0, kind, slice, 0, Status.DONE));  // remembers how far we have looked
        }
        return chunks;
    }

    /**
     * The insert time is not in the sort key, so finding new rows would mean reading that column for the whole table.
     * Parts written before the first new row was inserted cannot contain any, though, and are skipped by name. A part
     * created later, for example by a merge, is not on the list and is therefore read.
     */
    private String skipOldParts(Slice slice) {
        if (slice.insertedFrom() == null) {
            return "1";
        }
        long before = slice.insertedFrom() / 1_000_000 - CLOCK_MARGIN_SECONDS;
        String names = source.query("SELECT name FROM system.parts WHERE " + name.systemFilter() + " AND active AND modification_time < toDateTime("
                        + before + ") ORDER BY rows DESC LIMIT 5000").stream()
                .map(row -> Sql.string(row.text(0))).collect(Collectors.joining(","));
        return names.isEmpty() ? "1" : "_part NOT IN (" + names + ")";
    }

    synchronized boolean syncDue(Profile profile) {
        long due = Math.max(lastSync + profile.syncEvery().toMillis(), syncRetryAt);  // a new profile counts from the last time, too
        if (!ready || profile.syncEvery().isZero() || System.currentTimeMillis() < due) {
            return false;
        }
        // A small table can only be checked while nothing is open, so new rows have to wait for a check that is due.
        boolean checkFirst = isSmall() && dueCheck(profile) != Checks.NONE && failingChunks() == 0;
        // Chunks still waiting mean that the last round is not finished. The next one will simply cover more time.
        return !checkFirst && open.stream().noneMatch(chunk -> chunk.kind == Kind.LIVE && chunk.failures == 0);
    }

    /** Looks for updates of older rows, and plans the rows that were inserted since the last time. */
    void sync() {
        long update = readLatestUpdate();
        long from;
        long complete;
        synchronized (this) {
            latestUpdate = update;
            latestUpdateIsNews = true;
            from = copiedUpTo;
            complete = newestCompleteInsert();
        }
        long to = cutOff();
        if (to > from) {
            if (to > nothingAheadUntil) {
                nothingAheadUntil = findNothingAheadUntil(complete);
            }
            plan(Kind.LIVE, from, to);
        }
        sourceRows = countSourceRows();
        lastSync = System.currentTimeMillis();
        problem = null;
        failures = 0;
    }

    void syncFailed(Throwable e) {
        syncRetryAt = System.currentTimeMillis() + retryDelay(++failures) * 1000;
        report(e);
    }

    private long countSourceRows() {
        return source.number("SELECT sum(rows) FROM system.parts WHERE active AND " + name.systemFilter());
    }

    /** Number of the latest ALTER TABLE ... UPDATE that has been carried out completely. The numbers always increase. */
    private long readLatestUpdate() {
        return source.number("SELECT maxIf(" + UPDATE_NUMBER + ", is_done) FROM system.mutations WHERE " + name.systemFilter());
    }

    /** Includes updates that are still running. */
    private long newestUpdate() {
        return source.number("SELECT max(" + UPDATE_NUMBER + ") FROM system.mutations WHERE " + name.systemFilter());
    }

    // ---- Copying ----

    /** Chunks that this profile allows to be copied now. */
    synchronized List<Chunk> waiting(Profile profile) {
        long now = System.currentTimeMillis();
        return !ready ? List.of() : open.stream()
                .filter(chunk -> !chunk.isRunning() && chunk.retryAt <= now)
                .filter(chunk -> chunk.kind == Kind.INITIAL ? profile.backfill() : !profile.syncEvery().isZero())
                .toList();
    }

    void copy(Chunk chunk) {
        Transfer transfer = chunk.transfer;
        withStaging(staging -> {
            chunk.step = "waiting for merges on the destination";
            waitForMerges(transfer);
            chunk.step = "copying";
            Slice slice = withFutureRows(chunk.slice);
            boolean mayBeThere = chunk.kind == Kind.REPAIR || chunk.status == Status.PUBLISHING || copiedAhead(chunk);
            // What is removed from the destination has to be copied completely, whatever part of the source table it is in.
            long rows = copier.copy(pair, slice, mayBeThere ? "1" : skipOldParts(chunk.slice), staging, transfer);
            chunk.step = "publishing";
            publish(chunk, slice, mayBeThere, staging, rows, transfer.bytes());
        });
        finished(chunk);
    }

    private void publish(Chunk chunk, Slice slice, boolean mayBeThere, Staging staging, long rows, long bytes) {
        chunk.status = Status.PUBLISHING;
        ledger.save(name, chunk);
        if (mayBeThere && isOnDestination(slice)) {
            destination.execute("DELETE FROM " + name.sql() + " WHERE " + pair.condition(slice), Map.of("mutations_sync", "1"));
        }
        publishing.lock();
        try {
            staging.moveToTarget();
        } finally {
            publishing.unlock();
        }
        chunk.rows = rows;
        chunk.bytes = bytes;
        ledger.saveDone(name, chunk);
        chunk.status = Status.DONE;
    }

    private boolean isOnDestination(Slice slice) {
        return destination.number("SELECT count()" + pair.rows(slice)) > 0;
    }

    /** Too many small parts slow down reads, so the destination gets time to merge them. */
    private void waitForMerges(Transfer transfer) {
        String mostParts = "SELECT max(parts) FROM (SELECT count() AS parts FROM system.parts WHERE active AND " + name.systemFilter() + " GROUP BY partition_id)";
        while (destination.number(mostParts) > config.maxPartsPerPartition()) {
            try {
                Thread.sleep(5000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CancellationException("interrupted");
            }
            if (transfer.isCancelled()) {
                throw new CancellationException("cancelled");
            }
        }
    }

    private void withStaging(Consumer<Staging> work) {
        settleStaging();
        Staging idle = idleStaging.poll();
        Staging staging = idle != null ? idle : new Staging(destination, config.stateDatabase(), name);
        boolean done = false;
        try {
            work.accept(staging);
            done = true;
        } finally {
            (done ? idleStaging : unsettledStaging).add(staging);
        }
    }

    /** Rows of a failed attempt must not turn up after the next one, so whatever the server is still doing has to end first. */
    private void settleStaging() {
        settling.lock();
        try {
            for (Staging failed = unsettledStaging.peek(); failed != null; failed = unsettledStaging.peek()) {
                failed.drop();
                unsettledStaging.remove(failed);
            }
        } finally {
            settling.unlock();
        }
    }

    private void finished(Chunk chunk) {
        boolean initialDone;
        synchronized (this) {
            open.remove(chunk);
            if (chunk.kind != Kind.REPAIR) {
                rowsCopied += chunk.rows;
            }
            if (chunk.kind == Kind.INITIAL) {
                initialRowsDone += chunk.plannedRows;
            }
            initialDone = chunk.kind == Kind.INITIAL && !openInitial();
        }
        double seconds = chunk.transfer.seconds();
        events.info(name, "Copied %,d %s, %,.1f MB in %.1f s", chunk.rows, chunk.describe(), chunk.bytes / 1e6, seconds);
        if (initialDone) {
            events.info(name, "Initial copy finished");
        }
    }

    void failed(Chunk chunk, Throwable e) {
        chunk.failures++;
        chunk.error = e.getMessage() == null ? e.toString() : e.getMessage();
        long delay = retryDelay(chunk.failures);
        chunk.retryAt = System.currentTimeMillis() + delay * 1000;
        events.warn(name, "Copying %s failed, next try in %d s: %s", chunk.describe(), delay, chunk.error);
    }

    synchronized void retryNow() {
        retryAt = 0;
        lastSync = 0;
        syncRetryAt = 0;
        checkRetryAt = 0;
        open.forEach(chunk -> chunk.retryAt = 0);
    }

    synchronized void cancelTransfers() {
        open.stream().map(chunk -> chunk.transfer).filter(transfer -> transfer != null).forEach(Transfer::cancel);
    }

    // ---- Checking ----

    /** Called before check(), so that the same check is not started twice. */
    void checkStarts() {
        checking = true;
    }

    void requestCheck(Checks kind) {
        requestedCheck = kind == Checks.NONE ? null : kind;
        checkRetryAt = 0;
    }

    /** The comparison that is due under this profile, or NONE. */
    synchronized Checks dueCheck(Profile profile) {
        if (!ready || System.currentTimeMillis() < checkRetryAt || openInitial() || checking) {
            return Checks.NONE;
        }
        if (requestedCheck != null) {
            return requestedCheck;
        }
        boolean countsDue = profile.checks() != Checks.NONE && secondsSince("") > config.countCheckEvery().toSeconds();
        if (isSmall()) {
            return countsDue || updatesPending() && !profile.syncEvery().isZero() ? Checks.FULL : Checks.NONE;
        }
        if (profile.checks() == Checks.FULL && (updatesPending() || secondsSince("FULL") > config.fullCheckEvery().toSeconds())) {
            return Checks.FULL;
        }
        return countsDue ? Checks.COUNTS : Checks.NONE;
    }

    synchronized boolean canCheckNow() {
        return completeUpTo() != null;
    }

    private boolean openInitial() {
        return open.stream().anyMatch(chunk -> chunk.kind == Kind.INITIAL);
    }

    /** Small tables are compared and corrected by whole partitions, which readers never see half done. */
    boolean isSmall() {
        return pair.samePartitions && (pair.timeColumn == null || sourceRows <= config.smallTableRows());
    }

    /** The number may also be lower than the last one: counting starts again when the source table is created anew. */
    private synchronized boolean updatesPending() {
        long compared = checks.stream().filter(check -> !check.kind().equals("COUNTS")).mapToLong(Ledger.Check::lastUpdate).reduce(0, (older, newer) -> newer);
        return latestUpdateIsNews && latestUpdate != compared;
    }

    /** Seconds since the last check of this kind, or of any kind if empty. */
    private synchronized long secondsSince(String kind) {
        return checks.stream().filter(check -> !check.kind().equals("START") && (kind.isEmpty() || check.kind().equals(kind)))
                .mapToLong(check -> Instant.now().getEpochSecond() - check.finishedAt()).min().orElse(Long.MAX_VALUE);
    }

    /** Compares the table with the source and copies again whatever differs. */
    void check(Checks kind) {
        boolean small = isSmall();
        boolean full = small || kind == Checks.FULL;
        boolean wasNews;
        synchronized (this) {
            wasNews = latestUpdateIsNews;
            latestUpdateIsNews = wasNews && !full;
        }
        boolean done = false;
        try {
            long update = readLatestUpdate();
            Checks request = requestedCheck;
            Ledger.Check result = small ? checkPartitions(update) : checkHours(full, request != null, update);
            if (result == null) {
                return;  // it had to stop and will be due again
            }
            if (result.unresolved() > 0 && newestUpdate() > update) {
                result = result.resolved();  // rows are being updated right now, which leads to another check
            }
            ledger.save(name, result);
            synchronized (this) {
                checks.add(result);
            }
            if (requestedCheck == request) {
                requestedCheck = null;  // otherwise another kind was requested in the meantime
            }
            checkFailures = 0;
            done = true;
            report(result, small);
        } finally {
            synchronized (this) {
                latestUpdateIsNews |= wasNews && !done;
            }
            checking = false;
        }
    }

    /** A check may read a lot, so it is not repeated as eagerly as a copy: after 10 minutes, then 20, 40 and so on, up to 320. */
    void checkFailed(Throwable e) {
        long minutes = 10L << Math.min(checkFailures++, 5);
        checkRetryAt = System.currentTimeMillis() + minutes * 60_000;
        events.warn(name, "Check failed, next try in %d minutes: %s", minutes, e.getMessage() == null ? e.toString() : e.getMessage());
    }

    /**
     * The insert time up to which the destination should have every row, or null if a check has to wait. Swapping
     * partitions would drop newer rows, so there must not be any.
     */
    private synchronized Long completeUpTo() {
        if (open.isEmpty()) {
            return copiedUpTo;
        }
        boolean onlyNewRowsOpen = open.stream().allMatch(chunk -> chunk.kind == Kind.LIVE);
        return !isSmall() && onlyNewRowsOpen ? newestCompleteInsert() : null;
    }

    private long newestCompleteInsert() {
        return open.stream().filter(chunk -> chunk.kind == Kind.LIVE).mapToLong(chunk -> chunk.slice.insertedFrom()).min().orElse(copiedUpTo);
    }

    private Ledger.Check checkPartitions(long update) {
        publishing.lock();
        try {
            Long upTo = completeUpTo();
            if (upTo == null) {
                return null;
            }
            Slice all = withFutureRows(new Slice(null, null, null, upTo));
            Comparison found = copier.compare(pair, all, TablePair.partitionColumn(), true);
            long unresolved = 0;
            if (!found.different().isEmpty()) {
                withStaging(staging -> {
                    for (String partition : found.different().keySet()) {
                        copier.copy(pair, all, TablePair.inPartition(partition), staging, new Transfer(throttle));
                        staging.replaceInTarget(partition);
                    }
                    staging.clear();
                });
                unresolved = copier.compare(pair, all.withoutFutureRows(), TablePair.partitionColumn(), true).different().size();
            }
            noteFutureRows(found.futureRows());
            return new Ledger.Check("FULL", Instant.now().getEpochSecond(), update, found.rows(), found.different().size(), unresolved, found.extraRows());
        } finally {
            publishing.unlock();
        }
    }

    private Ledger.Check checkHours(boolean full, boolean requested, long update) {
        Long upTo = completeUpTo();
        if (upTo == null) {
            return null;
        }
        Slice all = new Slice(null, null, null, upTo);
        long width = pair.bucketSeconds(HOUR);
        long rows = 0;
        long extraRows = 0;
        long future = 0;
        List<Bucket> different = new ArrayList<>();
        // A full comparison reads every column, so it goes day by day to keep each query short.
        List<Slice> days = full ? copier.intervals(pair, withFutureRows(all), DAY).stream().map(day -> all.withTime(day, day + DAY)).toList() : List.of(all);
        for (Slice day : days) {
            if (schedule.isPaused() || !requested && schedule.active().checks().compareTo(full ? Checks.FULL : Checks.COUNTS) < 0) {
                events.info(name, "Check stopped at %s; it will start again when it is allowed to", schedule.isPaused() ? "your request" : "the change of load profile");
                return null;
            }
            Comparison found = copier.compare(pair, withFutureRows(day), pair.bucket(HOUR), full);
            rows += found.rows();
            extraRows += found.extraRows();
            future += found.futureRows();
            found.different().forEach((hour, size) -> different.add(new Bucket(Long.parseLong(hour), size)));
        }
        different.sort(Comparator.comparingLong(Bucket::start));
        noteFutureRows(future);

        long unresolved = 0;
        List<Chunk> repairs = planRepairs(Planner.join(all, different, width, config.chunkRows()));
        try {
            for (Chunk repair : repairs) {
                repair.transfer = new Transfer(throttle);
                copy(repair);
                unresolved += copier.compare(pair, repair.slice, pair.bucket(HOUR), full).different().size();
            }
        } finally {
            repairs.forEach(repair -> repair.transfer = null);  // after a failure, the rest wait to be copied like any other chunk
        }
        long covered = full ? update : 0;
        return new Ledger.Check(full ? "FULL" : "COUNTS", Instant.now().getEpochSecond(), covered, rows, different.size(), unresolved, extraRows);
    }

    private void noteFutureRows(long rows) {
        boolean news = rows != futureRows;
        futureRows = rows;
        if (news && rows > 0) {
            events.warn(name, "%s", futureRowsWarning());
        }
    }

    private List<Chunk> planRepairs(List<Part> parts) {
        if (parts.isEmpty()) {
            return List.of();
        }
        long batch = ledger.nextVersion();
        List<Chunk> repairs = new ArrayList<>();
        for (Part part : parts) {
            Chunk repair = new Chunk(batch, repairs.size(), Kind.REPAIR, part.slice(), part.rows(), Status.PENDING);
            repair.transfer = new Transfer(throttle);  // marks it as taken
            repairs.add(repair);
        }
        ledger.savePlan(name, repairs);
        synchronized (this) {
            open.addAll(repairs);
        }
        return repairs;
    }

    private void report(Ledger.Check check, boolean small) {
        String unit = small ? "partitions" : "hours";
        if (check.different() == 0) {
            events.info(name, "Checked: all %,d rows match the source%s", check.rows(), check.kind().equals("FULL") ? "" : " in number");
        } else {
            events.info(name, "Checked: %,d %s differed from the source and were copied again", check.different(), unit);
        }
        if (check.unresolved() > 0) {
            events.warn(name, "%,d %s still differ from the source after copying them again", check.unresolved(), unit);
        }
        if (check.extraRows() > 0) {
            events.warn(name, "The destination has %,d rows in %s that are empty on the source. They were left alone.", check.extraRows(), unit);
        }
    }

    // ---- Reporting ----

    record ActiveChunk(String description, String step, long plannedRows, long bytes, double seconds) {
    }

    record CheckResult(String kind, long finishedAt, long rows, long different, long unresolved, long extraRows) {
    }

    /** What the dashboard shows. Times are in seconds. */
    record View(String name, String state, String problem, Long lag, boolean lagTooHigh, long sourceRows, long rowsCopied,
                long initialRows, long initialRowsDone, int openChunks, List<ActiveChunk> active, CheckResult lastCheck,
                boolean updatesPending, List<String> warnings) {
    }

    synchronized View view() {
        List<ActiveChunk> active = new ArrayList<>();
        String failure = null;
        for (Chunk chunk : open) {
            Transfer transfer = chunk.transfer;
            if (transfer != null) {
                active.add(new ActiveChunk(chunk.describe(), chunk.step, chunk.plannedRows, transfer.bytes(), transfer.seconds()));
            } else if (chunk.failures > 0) {
                failure = chunk.error;
            }
        }
        CheckResult last = checks.stream().filter(check -> !check.kind().equals("START")).reduce((a, b) -> b)
                .map(c -> new CheckResult(c.kind(), c.finishedAt(), c.rows(), c.different(), c.unresolved(), c.extraRows())).orElse(null);
        String shown = problem != null ? problem : failure;
        Long lag = ready ? lagSeconds() : null;
        return new View(name.toString(), state(shown), shown, lag, lag != null && lag > config.maxLag().toSeconds(), sourceRows, rowsCopied,
                initialRows, initialRowsDone, open.size(), active, last, ready && updatesPending(), pair == null ? List.of() : warnings());
    }

    private List<String> warnings() {
        List<String> warnings = new ArrayList<>(pair.warnings);
        if (futureRows > 0) {
            warnings.add(futureRowsWarning());
        }
        return warnings;
    }

    private String futureRowsWarning() {
        return "%,d rows on the source have a wrong %s, which lies in the future. They are copied, too, but further rows like these only arrive with the next check."
                .formatted(futureRows, pair.insertColumn.name());
    }

    private String state(String shownProblem) {
        if (shownProblem != null) {
            return blocked && !ready ? "BLOCKED" : "RETRYING";
        }
        if (!ready) {
            return "STARTING";
        }
        if (checking) {
            return "CHECKING";
        }
        if (openInitial()) {
            return "INITIAL_COPY";
        }
        return open.isEmpty() ? "UP_TO_DATE" : "COPYING";
    }

    /** Age of the oldest inserted row that may still be missing, leaving aside the initial copy. */
    synchronized long lagSeconds() {
        return Math.max(0, System.currentTimeMillis() / 1000 - newestCompleteInsert() / 1_000_000);
    }

    synchronized long rowsCopied() {
        return rowsCopied;
    }

    synchronized long initialRowsLeft() {
        return initialRows - initialRowsDone;
    }

    synchronized int failingChunks() {
        return (int) open.stream().filter(chunk -> chunk.failures > 0).count();
    }

    /** Groups of rows that still differed after the last check had tried to repair them. */
    synchronized long unresolvedDifferences() {
        return checks.isEmpty() ? 0 : checks.getLast().unresolved();
    }

    long sourceRows() {
        return sourceRows;
    }
}
