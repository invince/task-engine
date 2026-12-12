package io.github.invince.taskengine.spring;

import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.engine.EngineAssembly;
import io.github.invince.taskengine.engine.StandardEngineBackendFactory;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import io.github.invince.taskengine.task.local.LocalCodec;
import io.github.invince.taskengine.task.local.LocalTaskBackendOps;
import io.github.invince.taskengine.worker.local.LocalWorkerBackendOps;
import java.util.List;
import java.util.Objects;

/** Factory for local in-memory engines (kept out of core: core must not depend on this module). */
public final class LocalTaskEngines {
    private LocalTaskEngines() {}

    public static TaskEngine local(EngineConfig config, HandlerRegistry registry) {
        return local(config, registry, List.of());
    }

    public static TaskEngine local(EngineConfig config, HandlerRegistry registry,
                                   List<TaskLifecycle> engineHooks) {
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(registry, "registry");
        var taskOps = new LocalTaskBackendOps(config.queue(), config.visibilityTimeout());
        var workerOps = new LocalWorkerBackendOps();
        var backend = new StandardEngineBackendFactory().of(taskOps, workerOps);
        return EngineAssembly.of(backend, config, registry, new LocalCodec(), engineHooks);
    }
}
