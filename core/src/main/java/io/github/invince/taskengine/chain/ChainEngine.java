package io.github.invince.taskengine.chain;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.TaskRef;
import io.github.invince.taskengine.api.TaskType;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Minimal chain facade over per-stage engines (one task type per engine).
 * Stages are declared by {@link Builder#stage}; continuation between stages
 * is carried by {@link ChainTypes#continuesTo} hooks on the stage types and
 * delivered by the source engine's outbox relay — this facade only routes
 * the entry submit to the right stage engine and owns no execution threads
 * of its own. Engines remain owned (started/closed) by the caller.
 */
public final class ChainEngine {
    private final Map<String, TaskEngine> stageEngines;

    private ChainEngine(Map<String, TaskEngine> stageEngines) {
        this.stageEngines = stageEngines;
    }

    public static Builder builder() {
        return new Builder();
    }

    private TaskEngine engineFor(TaskType<?, ?> type) {
        var engine = stageEngines.get(type.id());
        if (engine == null) {
            throw new IllegalArgumentException("no chain stage registered for type: " + type.id());
        }
        return engine;
    }

    /** Submit the entry task to its stage engine; later stages continue automatically. */
    public <I, O> TaskRef dispatch(TaskType<I, O> type, I input) {
        return engineFor(type).dispatch(type, input);
    }

    /** Synchronous entry execution on its stage engine (continuation still async via outbox). */
    public <I, O> O call(TaskType<I, O> type, I input, Duration timeout) {
        return engineFor(type).call(type, input, timeout);
    }

    public static final class Builder {
        private final Map<String, TaskEngine> stageEngines = new LinkedHashMap<>();
        private final List<String[]> links = new ArrayList<>();

        /** Register the engine serving {@code type} (one stage = one type = one engine). */
        public Builder stage(TaskType<?, ?> type, TaskEngine engine) {
            Objects.requireNonNull(type, "type");
            Objects.requireNonNull(engine, "engine");
            var prev = stageEngines.putIfAbsent(type.id(), engine);
            if (prev != null) {
                throw new IllegalStateException("duplicate chain stage for type: " + type.id());
            }
            return this;
        }

        /**
         * Declare a continuation edge {@code from -> to}: at build time the
         * source stage engine binds {@code to} as its outbox delivery target,
         * so the continuation hook's entry lands on the target stage engine.
         * Both types must already be registered via {@link #stage}.
         */
        public Builder link(TaskType<?, ?> from, TaskType<?, ?> to) {
            Objects.requireNonNull(from, "from");
            Objects.requireNonNull(to, "to");
            links.add(new String[]{from.id(), to.id()});
            return this;
        }

        public ChainEngine build() {
            if (stageEngines.isEmpty()) {
                throw new IllegalStateException("chain needs at least one stage");
            }
            for (String[] link : links) {
                var source = stageEngines.get(link[0]);
                var target = stageEngines.get(link[1]);
                if (source == null || target == null) {
                    throw new IllegalStateException("chain link references unregistered stage: "
                            + link[0] + " -> " + link[1]);
                }
                source.bindOutboxTarget(link[1], target);
            }
            return new ChainEngine(Map.copyOf(stageEngines));
        }
    }
}
