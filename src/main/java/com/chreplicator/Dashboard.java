package com.chreplicator;

import com.chreplicator.Config.Checks;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Set;

/** The data behind the web page, and its buttons. */
@RestController
@EnableScheduling
@RequestMapping("/api")
class Dashboard {

    private static final int SAMPLE_SECONDS = 10;
    private static final int SAMPLES = 360;  // one hour

    /** Average transfer rate over the ten seconds that end at this time. */
    record Sample(long time, double megabytesPerSecond) {
    }

    record ProfileView(String name, boolean chosen, int parallelChunks, int sourceThreads, double maxMBps, boolean backfill, long syncSeconds, String checks) {
    }

    /** @param initialSecondsLeft estimate for the rest of the initial copy; null while it does not advance */
    record Status(long time, boolean paused, String problem, ProfileView profile, Set<String> profiles, List<Sample> rate,
                  long initialRowsLeft, Long initialSecondsLeft, List<TableReplicator.View> tables, List<EventLog.Event> events) {
    }

    private record Progress(long time, long rowsLeft) {
    }

    private final Config config;
    private final Engine engine;
    private final Schedule schedule;
    private final Throttle throttle;
    private final EventLog events;

    // Guarded by this
    private final Deque<Sample> samples = new ArrayDeque<>();
    private final Deque<Progress> progress = new ArrayDeque<>();
    private long lastBytes;

    Dashboard(Config config, Engine engine, Schedule schedule, Throttle throttle, EventLog events) {
        this.config = config;
        this.engine = engine;
        this.schedule = schedule;
        this.throttle = throttle;
        this.events = events;
    }

    @Scheduled(fixedRate = SAMPLE_SECONDS * 1000)
    synchronized void sample() {
        long bytes = throttle.totalBytes();
        samples.addLast(new Sample(System.currentTimeMillis(), (bytes - lastBytes) / 1e6 / SAMPLE_SECONDS));
        lastBytes = bytes;
        progress.addLast(new Progress(System.currentTimeMillis(), initialRowsLeft()));
        if (samples.size() > SAMPLES) {
            samples.removeFirst();
        }
        if (progress.size() > 60) {  // ten minutes
            progress.removeFirst();
        }
    }

    private long initialRowsLeft() {
        return engine.tables().stream().mapToLong(TableReplicator::initialRowsLeft).sum();
    }

    private Long initialSecondsLeft() {
        if (progress.isEmpty()) {
            return null;
        }
        Progress first = progress.getFirst();
        Progress last = progress.getLast();
        long done = first.rowsLeft() - last.rowsLeft();
        return done <= 0 ? null : last.rowsLeft() * (last.time() - first.time()) / done / 1000;
    }

    @GetMapping("/status")
    synchronized Status status() {
        String name = schedule.activeName();
        Config.Profile p = config.profiles().get(name);
        var profile = new ProfileView(name, schedule.override() != null, p.parallelChunks(), p.sourceThreads(), p.maxMBps(), p.backfill(),
                p.syncEvery().toSeconds(), p.checks().name());
        return new Status(System.currentTimeMillis(), schedule.isPaused(), engine.problem(), profile, config.profiles().keySet(), List.copyOf(samples),
                initialRowsLeft(), initialSecondsLeft(), engine.tables().stream().map(TableReplicator::view).toList(), events.latest());
    }

    // Browsers do not let other web sites send this header, so those cannot press the buttons.

    @PostMapping(path = "/pause", headers = "X-Replicator")
    void pause(@RequestParam boolean paused) {
        schedule.pause(paused);
        events.info(null, paused ? "Paused" : "Resumed");
    }

    /** An empty name returns to the schedule. */
    @PostMapping(path = "/profile", headers = "X-Replicator")
    void profile(@RequestParam String name) {
        schedule.override(name.isEmpty() ? null : name);
        events.info(null, name.isEmpty() ? "Load profile follows the schedule again" : "Load profile fixed to " + name);
    }

    @PostMapping(path = "/check", headers = "X-Replicator")
    void check(@RequestParam String table, @RequestParam Checks kind) {
        engine.table(table).requestCheck(kind);
        events.info(TableName.parse(table), "Check requested");
    }

    @PostMapping(path = "/retry", headers = "X-Replicator")
    void retry(@RequestParam String table) {
        engine.table(table).retryNow();
    }

    @ExceptionHandler(IllegalArgumentException.class)
    @ResponseStatus(HttpStatus.BAD_REQUEST)
    String badRequest(IllegalArgumentException e) {
        return e.getMessage();
    }
}
