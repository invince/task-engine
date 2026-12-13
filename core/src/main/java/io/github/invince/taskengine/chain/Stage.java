package io.github.invince.taskengine.chain;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.TaskType;
import java.util.List;
import java.util.Objects;

/**
 * One chain stage: the engine serving {@code type} plus its outgoing
 * continuation edges. {@code next} empty = chain tail. The {@code type}
 * registered in {@code engine} should be the decorated copy produced by
 * {@link ChainTypes#stage} so terminal hooks carry the edges' mappers.
 */
public record Stage<I, O>(TaskEngine engine, TaskType<I, O> type, List<NextEdge> next) {
    public Stage {
        Objects.requireNonNull(engine, "engine");
        Objects.requireNonNull(type, "type");
        next = next == null ? List.of() : List.copyOf(next);
    }

    /** Varargs form: single-edge stages (the common case) need no list construction. */
    public Stage(TaskEngine engine, TaskType<I, O> type, NextEdge... next) {
        this(engine, type, next == null ? List.of() : List.of(next));
    }
}
