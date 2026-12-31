package com.chreplicator;

import com.chreplicator.Config.Checks;
import com.chreplicator.Config.Rule;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.core.io.ClassPathResource;
import org.springframework.core.io.Resource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

class ConfigTest {

    private static final Resource DEFAULTS = new ClassPathResource("application.yml");
    private static final String MINIMAL = """
            replicator:
              source.url: http://source:8123
              destination.url: http://destination:8123
              tables: [ { name: db.prices } ]
            """;

    private static Config load(String yaml) {
        return TestConfig.load(new ByteArrayResource(yaml.getBytes()), DEFAULTS);
    }

    @Test
    void serversAndTablesAreAllThatHasToBeSet() {
        Config config = load(MINIMAL);
        assertThat(config.tables().getFirst().insertTimeColumn()).isEqualTo("__insertTime");
        assertThat(config.tables().getFirst().overwriteExisting()).isFalse();
        assertThat(config.maxLag()).isEqualTo(Duration.ofHours(12));
        assertThat(config.profiles().get("peak").backfill()).isFalse();
        assertThat(config.profiles().get("peak").checks()).isEqualTo(Checks.NONE);
        assertThat(config.profiles().get("weekend").checks()).isEqualTo(Checks.FULL);
        new Schedule(config);  // accepts all rules
    }

    @Test
    void singleValuesOfAProfileCanBeChanged() {
        Config config = load(MINIMAL + "  profiles.peak.maxMBps: 10\n");
        assertThat(config.profiles().get("peak").maxMBps()).isEqualTo(10);
        assertThat(config.profiles().get("peak").syncEvery()).isEqualTo(Duration.ofHours(1));
        assertThat(config.profiles()).containsKeys("offpeak", "weekend");
    }

    @Test
    void defaultScheduleKeepsThePeakHoursInSingapore() {
        Schedule schedule = new Schedule(load(MINIMAL));
        String[][] expected = {  // 2026-06-01 is a Monday
                {"2026-06-01T04:59", "weekend"}, {"2026-06-01T05:00", "offpeak"}, {"2026-06-01T07:59", "offpeak"}, {"2026-06-01T08:00", "peak"},
                {"2026-06-05T19:59", "peak"}, {"2026-06-05T20:00", "offpeak"}, {"2026-06-06T05:59", "offpeak"}, {"2026-06-06T06:00", "weekend"},
                {"2026-06-07T12:00", "weekend"}};
        for (String[] each : expected) {
            assertThat(schedule.profileAt(LocalDateTime.parse(each[0]).atZone(ZoneId.of("Asia/Singapore")).toInstant())).as(each[0]).isEqualTo(each[1]);
        }
    }

    /** Clocks change in New York, where trading stops on Friday and starts again on Sunday at 17:00, but not in Singapore. */
    @Test
    void defaultWeekendIsFreeOfTradingAllYear() {
        Schedule schedule = new Schedule(load(MINIMAL));
        Instant start = Instant.parse("2026-01-01T00:00:00Z");
        for (Instant time = start; time.isBefore(start.plus(Duration.ofDays(365))); time = time.plus(Duration.ofMinutes(15))) {
            ZonedDateTime newYork = time.atZone(ZoneId.of("America/New_York"));
            boolean trading = switch (newYork.getDayOfWeek()) {
                case FRIDAY -> newYork.getHour() < 17;
                case SATURDAY -> false;
                case SUNDAY -> newYork.getHour() >= 17;
                default -> true;
            };
            if (trading) {
                assertThat(schedule.profileAt(time)).as("profile at %s", newYork).isNotEqualTo("weekend");
            }
        }
    }

    @Test
    void ownScheduleReplacesTheDefaultOne() {
        assertThat(load(MINIMAL).schedule()).extracting(Rule::profile).containsExactly("weekend", "peak");
        assertThat(load(MINIMAL + "  schedule: [ { profile: peak, from: \"08:00\", to: \"24:00\" } ]\n").schedule())
                .containsExactly(new Rule("peak", "MON-SUN", "08:00", "24:00"));
        assertThat(load(MINIMAL + "  schedule: []\n").schedule()).isEmpty();
    }

    @Test
    void durationsWithoutUnitAreMinutes() {
        Config config = load(MINIMAL + "  safetyLag: 20\n  profiles.peak.syncEvery: 90\n  profiles.weekend.syncEvery: 0\n");
        assertThat(config.safetyLag()).isEqualTo(Duration.ofMinutes(20));
        assertThat(config.profiles().get("peak").syncEvery()).isEqualTo(Duration.ofMinutes(90));
        assertThat(config.profiles().get("weekend").syncEvery()).isZero();
    }

    @Test
    void clickHouseSettingsKeepTheirNames() {
        assertThat(load(MINIMAL + "  sourceSettings: { max_memory_usage: 10000000000 }\n").sourceSettings())
                .containsExactly(entry("max_memory_usage", "10000000000"));
    }

    @Test
    void exampleFileIsValid() throws IOException {
        String example = Files.readString(Path.of("deploy/application.example.yml"));
        assertRefused(example, "source.url must look like");  // until SOURCE_HOST is filled in
        Config config = load(example.replace("SOURCE_HOST", "10.0.0.5"));
        assertThat(config.profiles()).isEqualTo(load(MINIMAL).profiles());
        assertThat(config.schedule()).isEqualTo(load(MINIMAL).schedule());
        new Schedule(config);
    }

    @Test
    void mistakesAreExplained() {
        assertRefused(MINIMAL + "  defaultProfile: typo\n", "replicator.defaultProfile must name one of the profiles [peak, offpeak, weekend]");
        assertRefused(MINIMAL + "  schedule: [ { profile: typo, from: \"08:00\", to: \"09:00\" } ]\n", "unknown profile: typo");
        assertRefused(MINIMAL + "  schedule: [ { profile: peak, from: \"08:00\" } ]\n", "every rule needs from and to");
        assertRefused(MINIMAL.replace("db.prices }", "db.prices }, { name: db.prices }"), "twice");
        assertRefused(MINIMAL.replace("db.prices", "prices"), "database.table, not prices");
        assertRefused(MINIMAL.replace("name:", "timeColumn:"), "database.table, not null");
        assertRefused(MINIMAL.replace("http://source:8123", "source:8123"), "source.url must look like");
        assertRefused(MINIMAL.replace("http://source:8123", "http://my_source:8123"), "underscore");
        assertRefused(MINIMAL.replaceFirst("  source.*\n", ""), "source.url is missing");
    }

    @Test
    void misspelledSettingsAreRefused() {
        assertRefused(MINIMAL + "  profiles.peak.maxMBsp: 10\n", "replicator.profiles.peak.maxmbsp");
        assertRefused(MINIMAL + "  profile.peak.maxMBps: 10\n", "replicator.profile.peak.maxmbps");
        assertRefused(MINIMAL.replace("db.prices }", "db.prices, overwriteExistng: true }"), "replicator.tables[0].overwriteexistng");
        assertRefused(MINIMAL + "  schedule: [ { profile: peak, day: MON, from: \"08:00\", to: \"09:00\" } ]\n", "replicator.schedule[0].day");
    }

    private static void assertRefused(String yaml, String reason) {
        assertThatThrownBy(() -> load(yaml)).rootCause().hasMessageContaining(reason);
    }
}
