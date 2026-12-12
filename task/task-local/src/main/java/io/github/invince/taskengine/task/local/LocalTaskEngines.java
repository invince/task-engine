package io.github.invince.taskengine.task.local;
import io.github.invince.taskengine.spi.NoOpWorkerBackendOps;
import io.github.invince.taskengine.spi.WorkerBackendOps;

import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.engine.EngineAssembly;
import io.github.invince.taskengine.engine.StandardEngineBackendFactory;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import io.github.invince.taskengine.task.local.LocalCodec;
import java.util.List;
import java.util.Objects;

/** Factory for local in-memory engines (kept out of core: core must not depend on this module). */
public final class LocalTaskEngines {
    private LocalTaskEngines() {}

    /**
     * Creates a local engine with the given worker backend
     * (typically {@code new LocalWorkerBackendOps()} from the worker-local module).
     */
    public static TaskEngine local(EngineConfig config, HandlerRegistry registry,
                                   WorkerBackendOps workerOps) {
        return local(config, registry, workerOps, java.util.List.of());
    }

    /** Producer-only local engine (no workers run tasks locally); pass a worker backend for execution. */
    public static TaskEngine local(EngineConfig config, HandlerRegistry registry) {
        return local(config, registry, new NoOpWorkerBackendOps(), java.util.List.of());
    }

    public static TaskEngine local(EngineConfig config, HandlerRegistry registry,
                                   WorkerBackendOps workerOps,
                                   java.util.List<io.github.invince.taskengine.lifecycle.TaskLifecycle> engineHooks) {
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(workerOps, "workerOps");
        var taskOps = new LocalTaskBackendOps(config.queue(), config.visibilityTimeout());
        var backend = new StandardEngineBackendFactory().of(taskOps, workerOps);
        return EngineAssembly.of(backend, config, registry, new LocalCodec(), engineHooks);
    }

}
