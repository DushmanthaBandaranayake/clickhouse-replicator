package com.chreplicator;

import org.springframework.stereotype.Component;

import java.time.DayOfWeek;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * Picks the load profile for the current time. A rule is either one weekly period ("FRI 17:00" to "SUN 17:00") or a
 * daily one ("03:00" to "12:00" on the given days, which may run past midnight). The first matching rule wins.
 */
@Component
public class Schedule {

    private static final int DAY = 24 * 60;
    private static final int WEEK = 7 * DAY;
    private static final Pattern TIME = Pattern.compile("([01]?\\d|2[0-3]):[0-5]\\d|24:00");

    private record Period(String profile, int start, int length) {
        boolean contains(int minuteOfWeek) {
            return Math.floorMod(minuteOfWeek - start, WEEK) < length;
        }
    }

    private final Config config;
    private final List<Period> periods = new ArrayList<>();
    private volatile String override;
    private volatile boolean paused;

    public Schedule(Config config) {
        this.config = config;
        config.schedule().forEach(this::add);
    }

    private void add(Config.Rule rule) {
        String[] from = rule.from().trim().split("\\s+");
        String[] to = rule.to().trim().split("\\s+");
        if (from.length != to.length || from.length > 2) {
            throw new ConfigException("replicator.schedule: write both ends as \"FRI 17:00\" or both as \"03:00\"");
        }
        if (from.length == 2) {
            int start = day(from[0]) * DAY + minute(from[1]);
            int end = day(to[0]) * DAY + minute(to[1]);
            periods.add(new Period(rule.profile(), start, length(end - start, WEEK)));
        } else {
            for (int day : days(rule.days())) {
                periods.add(new Period(rule.profile(), day * DAY + minute(from[0]), length(minute(to[0]) - minute(from[0]), DAY)));
            }
        }
    }

    /** Equal ends mean the whole day or week. */
    private static int length(int difference, int cycle) {
        int length = Math.floorMod(difference, cycle);
        return length == 0 ? cycle : length;
    }

    private static int minute(String time) {
        if (!TIME.matcher(time).matches()) {
            throw new ConfigException("replicator.schedule: " + time + " is not a time. Write times in quotes, like \"17:00\"; without them, YAML reads 17:00 as a number");
        }
        String[] parts = time.split(":");
        return Integer.parseInt(parts[0]) * 60 + Integer.parseInt(parts[1]);
    }

    private static int day(String name) {
        for (DayOfWeek day : DayOfWeek.values()) {
            if (name.length() >= 3 && day.name().startsWith(name.toUpperCase(Locale.ROOT))) {
                return day.ordinal();
            }
        }
        throw new ConfigException("replicator.schedule: unknown day " + name);
    }

    private static List<Integer> days(String list) {
        List<Integer> days = new ArrayList<>();
        for (String item : list.split(",")) {
            String[] ends = item.trim().split("-");
            int first = day(ends[0].trim());
            int last = day(ends[ends.length - 1].trim());
            for (int i = 0; i <= Math.floorMod(last - first, 7); i++) {
                days.add((first + i) % 7);
            }
        }
        return days;
    }

    String profileAt(Instant time) {
        ZonedDateTime local = time.atZone(config.timezone());
        int minuteOfWeek = local.getDayOfWeek().ordinal() * DAY + local.getHour() * 60 + local.getMinute();
        for (Period period : periods) {
            if (period.contains(minuteOfWeek)) {
                return period.profile();
            }
        }
        return config.defaultProfile();
    }

    String activeName() {
        String chosen = override;
        return chosen != null ? chosen : profileAt(Instant.now());
    }

    Config.Profile active() {
        return config.profiles().get(activeName());
    }

    /** While paused, nothing new starts. Chunks that are already being copied are finished. */
    boolean isPaused() {
        return paused;
    }

    void pause(boolean pause) {
        paused = pause;
    }

    String override() {
        return override;
    }

    /** Uses this profile regardless of the time, until called with null. */
    void override(String profile) {
        if (profile != null && !config.profiles().containsKey(profile)) {
            throw new IllegalArgumentException("Unknown profile " + profile);
        }
        override = profile;
    }
}
