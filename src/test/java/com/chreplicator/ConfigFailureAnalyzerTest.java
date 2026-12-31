package com.chreplicator;

import org.junit.jupiter.api.Test;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.core.io.ClassPathResource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

class ConfigFailureAnalyzerTest {

    private static String explain(String yaml) {
        Throwable failure = catchThrowable(() -> TestConfig.load(
                new ByteArrayResource(yaml.getBytes()), new ClassPathResource("application.yml")));
        return new ConfigFailureAnalyzer().analyze(failure).getDescription();
    }

    @Test
    void namesTheSettingThatHasToBeCorrected() {
        assertThat(explain("replicator.source.user: x")).isEqualTo("replicator.source.url is missing");
    }

    @Test
    void saysWhereAnUnknownSettingIs() {
        assertThat(explain("""
                replicator:
                  source.url: http://source:8123
                  destination.url: http://destination:8123
                  tables: [ { name: db.prices } ]
                  profiles.peak:
                    maxMBsp: 10
                """)).startsWith("There is no setting replicator.profiles.peak.maxmbsp.").contains("6:14");
    }

    @Test
    void leavesOtherFailuresAlone() {
        assertThat(new ConfigFailureAnalyzer().analyze(new IllegalStateException())).isNull();
    }
}
