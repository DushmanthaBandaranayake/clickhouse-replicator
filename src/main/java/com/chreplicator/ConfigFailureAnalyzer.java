package com.chreplicator;

import org.springframework.boot.context.properties.bind.UnboundConfigurationPropertiesException;
import org.springframework.boot.diagnostics.FailureAnalysis;
import org.springframework.boot.diagnostics.FailureAnalyzer;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;

import java.nio.file.Path;
import java.util.stream.Collectors;

/** Explains a mistake in application.yml without a stack trace. Registered in META-INF/spring.factories. */
@Order(Ordered.HIGHEST_PRECEDENCE)
class ConfigFailureAnalyzer implements FailureAnalyzer {

    @Override
    public FailureAnalysis analyze(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof ConfigException) {
                return explain(cause.getMessage(), cause);
            }
            if (cause instanceof UnboundConfigurationPropertiesException unknown) {
                return explain(unknown.getUnboundProperties().stream()
                        .map(setting -> "There is no setting " + setting.getName() + ". It is in " + setting.getOrigin() + " (line:column).")
                        .collect(Collectors.joining("\n")), cause);
            }
        }
        return null;
    }

    private static FailureAnalysis explain(String mistake, Throwable cause) {
        return new FailureAnalysis(mistake,
                "Correct application.yml and start again. It is read from the current directory, " + Path.of("").toAbsolutePath(), cause);
    }
}
