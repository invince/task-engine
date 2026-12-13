package io.github.invince.taskengine.spring;

import io.github.invince.taskengine.EngineManager;
import io.github.invince.taskengine.TaskEngine;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;

/**
 * Gauges polled live from engine status (see docs/04 §2.2 naming):
 * queue depth, in-flight, delayed depth, DLQ depth and active workers,
 * each tagged by queue. Counters live in {@link MetricsLifecycle}.
 */
public final class TaskEngineMeterBinder implements MeterBinder {
    private final EngineManager manager;

    public TaskEngineMeterBinder(EngineManager manager) {
        this.manager = manager;
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        for (TaskEngine engine : manager.engines().values()) {
            String queue = engine.config().queue();
            Gauge.builder("worker.queue.depth", engine, e -> (double) e.status().broker().ready())
                    .tag("queue", queue).register(registry);
            Gauge.builder("worker.tasks.in_flight", engine, e -> (double) e.status().broker().inFlight())
                    .tag("queue", queue).register(registry);
            Gauge.builder("worker.delayed.depth", engine, e -> (double) e.status().broker().delayed())
                    .tag("queue", queue).register(registry);
            Gauge.builder("worker.dlq.depth", engine, e -> (double) e.status().broker().deadLetters())
                    .tag("queue", queue).register(registry);
            Gauge.builder("worker.workers.active", engine, e -> (double) e.status().activeWorkers())
                    .tag("queue", queue).register(registry);
        }
    }
}
