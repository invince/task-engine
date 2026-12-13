package io.github.invince.taskengine.spring;

import io.github.invince.taskengine.api.TaskContext;
import io.github.invince.taskengine.api.TaskRef;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Counter;

/**
 * Engine-level lifecycle hook counting task outcomes (see docs/04 §2.2):
 * submitted {queue,type,role}, completed {queue,type,outcome},
 * retried {queue,type}, dead_lettered {queue,type,reason}.
 * One instance per engine, created by the auto-configuration when a
 * MeterRegistry is present.
 */
final class MetricsLifecycle implements TaskLifecycle {
    private final MeterRegistry registry;
    private final String queue;
    private final String role;

    MetricsLifecycle(MeterRegistry registry, String queue, String role) {
        this.registry = registry;
        this.queue = queue;
        this.role = role;
    }

    private Counter counter(String name, String... tags) {
        return registry.counter(name, tags);
    }

    @Override
    public void onSubmitted(TaskRef ref) {
        counter("worker.tasks.submitted",
                "queue", queue, "type", ref.typeId(), "role", role).increment();
    }

    @Override
    public void onSuccess(TaskContext ctx, Object result) {
        counter("worker.tasks.completed",
                "queue", queue, "type", ctx.typeId(), "outcome", "success").increment();
    }

    @Override
    public void onRetry(TaskContext ctx, Throwable error, int nextAttempt) {
        counter("worker.tasks.retried",
                "queue", queue, "type", ctx.typeId()).increment();
    }

    @Override
    public void onFailure(TaskContext ctx, Throwable error) {
        counter("worker.tasks.completed",
                "queue", queue, "type", ctx.typeId(), "outcome", "failure").increment();
        counter("worker.tasks.dead_lettered",
                "queue", queue, "type", ctx.typeId(),
                "reason", error.getClass().getSimpleName()).increment();
    }
}
