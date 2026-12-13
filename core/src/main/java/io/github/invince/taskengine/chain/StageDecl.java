package io.github.invince.taskengine.chain;

import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.TaskType;
import java.util.Objects;
import java.util.function.Function;

/**
 * Builder-level stage declaration for the integrated assembly path: the
 * engine is created by {@link ChainedEngine} from {@code config} + the
 * decorated type, so users never decorate types or bind targets by hand.
 *
 * @param fromPrevious incoming-edge mapper applied to the parent stage's
 *                     result; null for the root stage. An {@link Iterable}
 *                     result expands to one task per element (1:N).
 */
public record StageDecl<I, O>(EngineConfig config, TaskType<I, O> type,
                              Function<Object, ?> fromPrevious) {
    public StageDecl {
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(type, "type");
    }

    /** Root stage (no incoming edge). */
    public static <I, O> StageDecl<I, O> root(EngineConfig config, TaskType<I, O> type) {
        return new StageDecl<>(config, type, null);
    }

    /** Child stage continuing from its parent stage's result via {@code fromPrevious}. */
    public static <I, O> StageDecl<I, O> child(EngineConfig config, TaskType<I, O> type,
                                               Function<Object, ?> fromPrevious) {
        return new StageDecl<>(config, type, Objects.requireNonNull(fromPrevious, "fromPrevious"));
    }
}
