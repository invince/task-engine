package io.github.invince.taskengine;

import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.engine.EngineAssembly;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import io.github.invince.taskengine.spi.Codec;
import io.github.invince.taskengine.spi.EngineBackend;
import java.util.List;
import java.util.Objects;

/**
 * The single engine factory. The engine itself is backend-agnostic: local,
 * Redis, or any future backend differ only in the EngineBackend passed in.
 */
public final class TaskEngines {
    private TaskEngines() {}

    public static TaskEngine of(EngineBackend backend, EngineConfig config,
                                HandlerRegistry registry, Codec codec) {
        return of(backend, config, registry, codec, List.of());
    }

    public static TaskEngine of(EngineBackend backend, EngineConfig config,
                                HandlerRegistry registry, Codec codec,
                                List<TaskLifecycle> engineHooks) {
        Objects.requireNonNull(backend, "backend");
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(codec, "codec");
        Objects.requireNonNull(engineHooks, "engineHooks");
        return EngineAssembly.of(backend, config, registry, codec, engineHooks);
    }
}
