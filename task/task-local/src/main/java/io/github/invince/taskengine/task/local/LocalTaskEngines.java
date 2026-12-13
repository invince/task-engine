package io.github.invince.taskengine.task.local;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.TaskEngines;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.engine.StandardEngineBackendFactory;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import io.github.invince.taskengine.spi.NoOpWorkerBackendOps;
import io.github.invince.taskengine.spi.MonitorBackendOps;
import io.github.invince.taskengine.spi.WorkerBackendOps;
import io.github.invince.taskengine.worker.local.LocalWorkerBackendOps;
import java.util.List;
import java.util.Objects;

/**
 * Default local assembly: local task backend + local worker backend + local codec.
 * The engine itself is backend-agnostic (see core TaskEngines.of); this factory
 * only picks the local defaults so simple usages need one line.
 */
public final class LocalTaskEngines {
    private LocalTaskEngines() {}

    /** Default local engine (local task + local worker + local codec). */
    public static TaskEngine local(EngineConfig config, HandlerRegistry registry) {
        return local(config, registry, new LocalWorkerBackendOps(), List.of());
    }

    /** Local engine with a caller-chosen worker backend (e.g. NoOp for producer-only). */
    public static TaskEngine local(EngineConfig config, HandlerRegistry registry,
                                   WorkerBackendOps workerOps) {
        return local(config, registry, workerOps, List.of());
    }

    public static TaskEngine local(EngineConfig config, HandlerRegistry registry,
                                   WorkerBackendOps workerOps,
                                   List<TaskLifecycle> engineHooks) {
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(workerOps, "workerOps");
        var taskOps = new LocalTaskBackendOps(config.queue(), config.visibilityTimeout());
        var backend = new StandardEngineBackendFactory().of(taskOps, workerOps);
        return TaskEngines.of(backend, config, registry, new LocalCodec(), engineHooks);
    }

    /** Local engine with a monitoring store wired as the third aggregated backend component. */
    public static TaskEngine local(EngineConfig config, HandlerRegistry registry,
                                   WorkerBackendOps workerOps,
                                   List<TaskLifecycle> engineHooks,
                                   MonitorBackendOps monitorOps) {
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(workerOps, "workerOps");
        var taskOps = new LocalTaskBackendOps(config.queue(), config.visibilityTimeout());
        var backend = new StandardEngineBackendFactory().of(taskOps, workerOps, monitorOps);
        return TaskEngines.of(backend, config, registry, new LocalCodec(), engineHooks);
    }

}
