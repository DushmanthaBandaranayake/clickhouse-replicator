package com.chreplicator;

import com.chreplicator.Config.Rule;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ScheduleTest {

    private static final ZoneId NEW_YORK = ZoneId.of("America/New_York");
    private static final Rule WEEKEND = new Rule("weekend", "MON-SUN", "FRI 17:00", "SUN 17:00");
    private static final Rule PEAK = new Rule("peak", "MON-FRI", "03:00", "12:00");

    private static Schedule schedule(Rule... rules) {
        return new Schedule(TestConfig.with(NEW_YORK, List.of(rules)));
    }

    /** 2026-06-01 is a Monday. */
    private static String at(Schedule schedule, String localTime) {
        return schedule.profileAt(LocalDateTime.parse(localTime).atZone(NEW_YORK).toInstant());
    }

    @Test
    void weeklyPeriodIncludesItsStartAndExcludesItsEnd() {
        Schedule schedule = schedule(WEEKEND, PEAK);
        assertThat(at(schedule, "2026-06-05T16:59")).isEqualTo("offpeak");
        assertThat(at(schedule, "2026-06-05T17:00")).isEqualTo("weekend");
        assertThat(at(schedule, "2026-06-06T08:00")).isEqualTo("weekend");
        assertThat(at(schedule, "2026-06-07T16:59")).isEqualTo("weekend");
        assertThat(at(schedule, "2026-06-07T17:00")).isEqualTo("offpeak");
    }

    @Test
    void dailyPeriodAppliesOnTheGivenDays() {
        Schedule schedule = schedule(PEAK);
        assertThat(at(schedule, "2026-06-01T02:59")).isEqualTo("offpeak");
        assertThat(at(schedule, "2026-06-01T03:00")).isEqualTo("peak");
        assertThat(at(schedule, "2026-06-05T11:59")).isEqualTo("peak");
        assertThat(at(schedule, "2026-06-05T12:00")).isEqualTo("offpeak");
        assertThat(at(schedule, "2026-06-06T05:00")).isEqualTo("offpeak");
    }

    @Test
    void dailyPeriodMayRunPastMidnight() {
        Schedule schedule = schedule(new Rule("peak", "FRI, SUN", "22:00", "06:00"));
        assertThat(at(schedule, "2026-06-05T21:59")).isEqualTo("offpeak");
        assertThat(at(schedule, "2026-06-06T05:59")).isEqualTo("peak");
        assertThat(at(schedule, "2026-06-06T22:30")).isEqualTo("offpeak");
        assertThat(at(schedule, "2026-06-08T05:59")).as("Monday morning still belongs to Sunday's period").isEqualTo("peak");
        assertThat(at(schedule, "2026-06-08T06:00")).isEqualTo("offpeak");
    }

    @Test
    void acceptsTheUsualWaysToWriteATime() {
        Schedule schedule = schedule(new Rule("peak", "mon, WED-Thursday", "9:00", "24:00"));
        assertThat(at(schedule, "2026-06-01T08:59")).isEqualTo("offpeak");
        assertThat(at(schedule, "2026-06-01T23:59")).isEqualTo("peak");
        assertThat(at(schedule, "2026-06-02T12:00")).isEqualTo("offpeak");
        assertThat(at(schedule, "2026-06-04T09:00")).isEqualTo("peak");
        assertThat(at(schedule, "2026-06-05T00:00")).isEqualTo("offpeak");
    }

    @Test
    void firstMatchingRuleWins() {
        Rule always = new Rule("peak", "MON-SUN", "00:00", "00:00");
        assertThat(at(schedule(WEEKEND, always), "2026-06-06T12:00")).isEqualTo("weekend");
        assertThat(at(schedule(always, WEEKEND), "2026-06-06T12:00")).isEqualTo("peak");
    }

    @Test
    void followsLocalTimeWhenClocksChange() {
        Schedule schedule = schedule(WEEKEND);
        // Clocks go forward on Sunday, 8 March 2026: 17:00 is 21:00 UTC that day, one hour earlier than the week before.
        assertThat(schedule.profileAt(java.time.Instant.parse("2026-03-01T21:30:00Z"))).isEqualTo("weekend");
        assertThat(schedule.profileAt(java.time.Instant.parse("2026-03-08T20:59:00Z"))).isEqualTo("weekend");
        assertThat(schedule.profileAt(java.time.Instant.parse("2026-03-08T21:30:00Z"))).isEqualTo("offpeak");
    }

    @Test
    void overrideWinsUntilItIsRemoved() {
        Schedule schedule = schedule(new Rule("peak", "MON-SUN", "00:00", "00:00"));
        schedule.override("weekend");
        assertThat(schedule.activeName()).isEqualTo("weekend");
        schedule.override(null);
        assertThat(schedule.activeName()).isEqualTo("peak");
        assertThatThrownBy(() -> schedule.override("typo")).hasMessageContaining("typo");
    }

    @Test
    void refusesRulesItDoesNotUnderstand() {
        assertThatThrownBy(() -> schedule(new Rule("peak", "MON-SUN", "FRI 17:00", "12:00"))).hasMessageContaining("both");
        assertThatThrownBy(() -> schedule(new Rule("peak", "WORKDAYS", "03:00", "12:00"))).hasMessageContaining("WORKDAYS");
        for (String time : List.of("720", "17", "1700", "25:00", "12:60", "24:01", "noon")) {
            assertThatThrownBy(() -> schedule(new Rule("peak", "MON-SUN", "03:00", time))).hasMessageContaining(time + " is not a time");
        }
    }
}
