package com.chreplicator;

import com.chreplicator.Config.Checks;
import com.chreplicator.Config.Profile;
import jakarta.annotation.PreDestroy;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/** Decides what runs when: once a second it starts whatever is due and fits the current load profile. */
@Component
public class Engine {

    /** @param tableRows size of the table, read once so that sorting sees a constant value */
    private record Work(TableReplicator table, Chunk chunk, long tableRows) {
    }

    private final Config config;
    private final Servers servers;
    private final Schedule schedule;
    private final Throttle throttle;
    private final EventLog events;
    private final Ledger ledger;
    private final ApplicationArguments arguments;
    private final List<TableReplicator> tables;

    private final ExecutorService tasks = Executors.newVirtualThreadPerTaskExecutor();
    /** Tables that are being prepared or planned at the moment. */
    private final Set<TableReplicator> busy = ConcurrentHashMap.newKeySet();
    private final AtomicInteger copying = new AtomicInteger();
    private final AtomicBoolean checkingLargeTable = new AtomicBoolean();
    /** Set after any failure: both servers have to answer before anything else starts, so an outage is reported only once. */
    private volatile boolean inDoubt;
    private volatile boolean stopping;
    private volatile String problem;
    private boolean opened;
    private String lastProfile;

    public Engine(Config config, Servers servers, Schedule schedule, Throttle throttle, EventLog events, ApplicationArguments arguments) {
        this.config = config;
        this.servers = servers;
        this.schedule = schedule;
        this.throttle = throttle;
        this.events = events;
        this.arguments = arguments;
        this.ledger = new Ledger(servers.destination, config.stateDatabase());
        this.tables = config.tables().stream()
                .map(table -> new TableReplicator(config, table, schedule, servers.source, servers.destination, ledger, events, throttle))
                .toList();
    }

    /** Runs only after the web server has taken its port, which keeps a second copy on this machine from starting. */
    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        if (!ReplicatorApplication.isCheckOnly(arguments)) {
            Thread.ofPlatform().name("scheduler").start(this::run);
        }
    }

    private void run() {
        while (!stopping) {
            long pause = 1000;
            try {
                if (!opened) {
                    open();
                }
                tick();
                problem = null;
            } catch (RuntimeException | Error e) {
                if (stopping) {
                    return;
                }
                String message = e.getMessage() == null ? e.toString() : e.getMessage();
                if (!message.equals(problem)) {
                    events.warn(null, "%s", message);
                }
                problem = message;
                pause = 10_000;
            }
            try {
                Thread.sleep(pause);
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    private void open() {
        servers.requireDifferent();
        ledger.open();
        Staging.dropAll(servers.destination, config.stateDatabase());
        opened = true;
    }

    private void tick() {
        String name = schedule.activeName();
        Profile profile = config.profiles().get(name);
        throttle.limit(profile.maxMBps());
        if (!name.equals(lastProfile)) {
            events.info(null, "Load profile: %s (parallel chunks: %d, threads per query: %d, %s, initial copy %s)", name, profile.parallelChunks(),
                    profile.sourceThreads(), profile.maxMBps() == 0 ? "no rate limit" : profile.maxMBps() + " MB/s", profile.backfill() ? "on" : "off");
            lastProfile = name;
        }
        if (schedule.isPaused()) {
            return;
        }
        if (inDoubt) {
            servers.ping();
            inDoubt = false;
        }
        for (TableReplicator table : tables) {
            if (!table.isReady() && table.mayRetry()) {
                startTask(table, table::prepare, table::setupFailed);
            } else if (table.syncDue(profile)) {
                startTask(table, () -> table.sync(profile.syncEvery()), table::syncFailed);
            }
        }
        startCopies(profile);
        startChecks(profile);
    }

    private void startTask(TableReplicator table, Runnable task, Consumer<Throwable> onFailure) {
        if (busy.add(table)) {
            inBackground(task, onFailure, () -> busy.remove(table));
        }
    }

    private void inBackground(Runnable work, Consumer<Throwable> onFailure, Runnable atEnd) {
        tasks.submit(() -> {
            try {
                work.run();
            } catch (RuntimeException | Error e) {
                if (!stopping) {
                    inDoubt = true;
                    onFailure.accept(e);
                }
            } finally {
                atEnd.run();
            }
        });
    }

    /** New rows come first, then repairs, then old data; the smallest tables first, and the oldest rows first. */
    private void startCopies(Profile profile) {
        List<Work> waiting = tables.stream()
                .flatMap(table -> table.waiting(profile).stream().map(chunk -> new Work(table, chunk, table.sourceRows())))
                .sorted(Comparator.comparing((Work work) -> work.chunk().kind)
                        .thenComparing(Work::tableRows)
                        .thenComparing(work -> work.table().name.toString())
                        .thenComparing(work -> work.chunk().batch)
                        .thenComparing(work -> work.chunk().number))
                .toList();
        for (Work work : waiting) {
            if (copying.get() >= profile.parallelChunks()) {
                return;
            }
            copying.incrementAndGet();
            work.chunk().transfer = new Transfer(throttle);
            inBackground(() -> work.table().copy(work.chunk()), e -> work.table().failed(work.chunk(), e), () -> {
                work.chunk().transfer = null;
                copying.decrementAndGet();
            });
        }
    }

    /** Small tables take seconds. A large one can take an hour, so there is only one of those at a time. */
    private void startChecks(Profile profile) {
        for (TableReplicator table : tables) {
            Checks due = table.dueCheck(profile);
            if (due == Checks.NONE || !table.canCheckNow()) {
                continue;
            }
            boolean large = !table.isSmall();
            if (large && !checkingLargeTable.compareAndSet(false, true)) {
                continue;
            }
            table.checkStarts();
            inBackground(() -> table.check(due), table::checkFailed, () -> {
                if (large) {
                    checkingLargeTable.set(false);
                }
            });
        }
    }

    @PreDestroy
    public void stop() throws InterruptedException {
        stopping = true;
        tables.forEach(TableReplicator::cancelTransfers);
        tasks.shutdown();
        if (!tasks.awaitTermination(30, TimeUnit.SECONDS)) {
            tasks.shutdownNow();
        }
    }

    // ---- Used by the dashboard ----

    List<TableReplicator> tables() {
        return tables;
    }

    TableReplicator table(String name) {
        return tables.stream().filter(table -> table.name.toString().equals(name)).findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unknown table " + name));
    }

    String problem() {
        return problem;
    }
}
