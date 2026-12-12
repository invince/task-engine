package io.github.invince.taskengine;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.spi.Codec;
import io.github.invince.taskengine.spi.EngineBackend;

import io.github.invince.taskengine.engine.EngineImpl;
import java.util.Objects;

/** Generic assembly entry point. Backend-specific factories live in their own modules. */
public final class TaskEngines {
    private TaskEngines() {}

    public static TaskEngine of(EngineBackend backend, EngineConfig config,
                                HandlerRegistry registry, Codec codec) {
        return of(backend, config, registry, codec, java.util.List.of());
    }

    public static TaskEngine of(EngineBackend backend, EngineConfig config,
                                HandlerRegistry registry, Codec codec,
                                java.util.List<io.github.invince.taskengine.lifecycle.TaskLifecycle> engineHooks) {
        Objects.requireNonNull(backend, "backend");
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(codec, "codec");
        return new EngineImpl(backend, config, registry, codec, engineHooks);
    }
}
