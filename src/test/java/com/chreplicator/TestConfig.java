package com.chreplicator;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.io.Resource;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;

final class TestConfig {

    private TestConfig() {
    }

    /** Profiles peak, offpeak (the default) and weekend, with these rules. */
    static Config with(ZoneId zone, List<Config.Rule> rules) {
        var profile = new Config.Profile(1, 1, 0, true, Duration.ofMinutes(15), Config.Checks.NONE);
        var server = new Config.Server("http://localhost:8123", "default", "");
        return new Config(server, server, "replicator", List.of(new Config.Table("db.t", "__insertTime", null, false)),
                Duration.ofMinutes(15), Duration.ofHours(12), 1000, 1000, 300, Duration.ofHours(6), Duration.ofDays(6), zone,
                Map.of("peak", profile, "offpeak", profile, "weekend", profile), rules, "offpeak", Map.of(), Map.of());
    }

    /** Reads files the way the application does; earlier ones win. */
    static Config load(Resource... files) {
        try (var context = new AnnotationConfigApplicationContext()) {
            for (Resource file : files) {
                new YamlPropertySourceLoader().load(file.getDescription(), file).forEach(context.getEnvironment().getPropertySources()::addLast);
            }
            context.register(Properties.class);
            context.refresh();
            return context.getBean(Config.class);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @EnableConfigurationProperties(Config.class)
    static class Properties {
    }
}
