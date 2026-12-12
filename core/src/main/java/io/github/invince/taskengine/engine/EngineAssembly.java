package io.github.invince.taskengine.engine;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import io.github.invince.taskengine.spi.Codec;
import io.github.invince.taskengine.spi.EngineBackend;

import java.util.List;
import java.util.Objects;

/** Internal assembly entry used by backend factories (local/redis) and the starter. */
public final class EngineAssembly {
    private EngineAssembly() {}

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
        return new EngineImpl(backend, config, registry, codec, engineHooks);
    }
}
