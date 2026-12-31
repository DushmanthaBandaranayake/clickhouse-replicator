package com.chreplicator;

import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

import java.util.List;

@SpringBootApplication
@ConfigurationPropertiesScan
public class ReplicatorApplication {

    public static void main(String[] args) {
        // ClickHouse closes idle connections after a few seconds. Closing ours first avoids writing to a dead one.
        System.setProperty("jdk.httpclient.keepalive.timeout", "1");

        var application = new SpringApplication(ReplicatorApplication.class);
        boolean checkOnly = List.of(args).contains("--check");
        if (checkOnly) {
            application.setWebApplicationType(WebApplicationType.NONE);
        }
        var context = application.run(args);
        if (checkOnly) {
            System.exit(context.getBean(Preflight.class).run() ? 0 : 1);
        }
    }

    static boolean isCheckOnly(ApplicationArguments arguments) {
        return arguments.containsOption("check");
    }
}
