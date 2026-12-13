package io.github.invince.taskengine.chain;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.TaskType;
import java.util.Objects;
import java.util.function.Function;

/**
 * One entry of a chain layer: where the stage runs (a config for the
 * builder to create its engine from, or a pre-built engine) and the mapper
 * that turns the previous layer's stage result into this entry's input.
 *
 * <p>Two forms:
 * <ul>
 *   <li>config form {@code new LayerEntry<>(config, type, fromPrevious)} —
 *       the builder decorates the type (when the entry is a parent) and
 *       creates the engine via the supplied factory;</li>
 *   <li>pre-built form {@link #prebuilt(TaskEngine, Function)} — an existing
 *       engine (plain or a nested ChainedEngine) used as-is; its sole type
 *       is derived from the engine. Pre-built entries can be leaves or
 *       pre-decorated parents (decorate their type before creating them).</li>
 * </ul>
 * <p>{@code fromPrevious} may be null only for the root (head) entry; the
 * builder validates placement.
 */
public record LayerEntry<I, O>(EngineConfig config, TaskType<I, O> type,
                               Function<Object, ?> fromPrevious, TaskEngine engine) {

    /** Config form: the builder creates the engine for this entry. */
    public LayerEntry(EngineConfig config, TaskType<I, O> type, Function<Object, ?> fromPrevious) {
        this(config, type, fromPrevious, null);
    }

    public LayerEntry {
        if (engine != null) {
            var sole = engine.soleType();
            if (sole.isEmpty()) {
                throw new IllegalArgumentException("prebuilt entry engine must serve exactly one type");
            }
            @SuppressWarnings("unchecked")
            var soleType = (TaskType<I, O>) sole.get();
            if (type != null && !soleType.id().equals(type.id())) {
                throw new IllegalArgumentException("prebuilt entry type " + type.id()
                        + " does not match the engine's sole type " + soleType.id());
            }
            type = soleType;
            if (config == null) config = engine.config();
        }
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(type, "type");
    }

    /**
     * Pre-built engine entry: the engine (plain or nested ChainedEngine)
     * is used as-is and its sole type becomes this entry's type.
     */
    @SuppressWarnings("unchecked")
    public static <I> LayerEntry<I, ?> prebuilt(TaskEngine engine, Function<Object, ?> fromPrevious) {
        Objects.requireNonNull(engine, "engine");
        var sole = engine.soleType()
                .orElseThrow(() -> new IllegalArgumentException("prebuilt entry engine must serve exactly one type"));
        return new LayerEntry<>(null, (TaskType<I, ?>) sole, fromPrevious, engine);
    }
}
