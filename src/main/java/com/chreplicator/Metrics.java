package com.chreplicator;

import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import org.springframework.stereotype.Component;

import java.util.function.ToDoubleFunction;

/** Numbers for monitoring systems, at /actuator/prometheus. */
@Component
class Metrics implements MeterBinder {

    private final Engine engine;
    private final Throttle throttle;

    Metrics(Engine engine, Throttle throttle) {
        this.engine = engine;
        this.throttle = throttle;
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        FunctionCounter.builder("replicator.transferred", throttle, Throttle::totalBytes).baseUnit("bytes")
                .description("Compressed data sent to the destination").register(registry);
        for (TableReplicator table : engine.tables()) {
            FunctionCounter.builder("replicator.rows.copied", table, TableReplicator::rowsCopied)
                    .tag("table", table.name.toString()).description("Rows copied since the first start").register(registry);
            gauge(registry, table, "replicator.ready", "Whether the table is being replicated", t -> t.isReady() ? 1 : 0);
            gauge(registry, table, "replicator.lag.seconds", "Age of the oldest new row that may still be missing", t -> t.isReady() ? t.lagSeconds() : Double.NaN);
            gauge(registry, table, "replicator.initial.rows.left", "Rows still to be copied by the initial copy", TableReplicator::initialRowsLeft);
            gauge(registry, table, "replicator.chunks.failing", "Chunks whose last attempt failed", TableReplicator::failingChunks);
            gauge(registry, table, "replicator.differences.unresolved", "Differences the last check could not repair", TableReplicator::unresolvedDifferences);
        }
    }

    private static void gauge(MeterRegistry registry, TableReplicator table, String name, String description, ToDoubleFunction<TableReplicator> value) {
        Gauge.builder(name, table, value).tag("table", table.name.toString()).description(description).register(registry);
    }
}
