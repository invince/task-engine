package io.github.invince.taskengine.chain;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * One chain stage: the engine serving {@code type} plus its outgoing
 * continuation edges. {@code next} empty = chain tail. The {@code type}
 * registered in {@code engine} should be the decorated copy produced by
 * {@link #decorate} so terminal hooks carry the edges' mappers (the
 * integrated {@code ChainedEngine.Builder.stage(...)} path decorates
 * automatically; pre-built engines need this explicit decoration).
 */
public record Stage<I, O>(TaskEngine engine, TaskType<I, O> type, List<NextEdge> next) {
    public Stage {
        Objects.requireNonNull(engine, "engine");
        Objects.requireNonNull(type, "type");
        next = next == null ? List.of() : List.copyOf(next);
    }

    /**
     * A stage type decorated with its outgoing edges, paired with the edge
     * list that produced it. Register {@link #type} in the stage engine and
     * declare the stage to ChainedEngine via {@link #toStage} — the edges
     * are mentioned exactly once, at decoration time.
     */
    public record Decorated<I, O>(TaskType<I, O> type, List<NextEdge> edges) {
        public Decorated {
            Objects.requireNonNull(type, "type");
            edges = List.copyOf(Objects.requireNonNull(edges, "edges"));
        }

        public Stage<I, O> toStage(TaskEngine engine) {
            return new Stage<>(engine, type, edges);
        }
    }

    /** Single-edge form: the common one-successor stage needs no list construction. */
    public static <I, O> Decorated<I, O> decorate(TaskType<I, O> type, NextEdge edge) {
        Objects.requireNonNull(edge, "edge");
        return decorate(type, List.of(edge));
    }

    /**
     * Build the decorated stage type from its outgoing edges: one terminal
     * hook per edge (success hook, or dead-letter hook for failure edges)
     * applies the edge mapper and enqueues onto the bound target engine
     * (binding is wired by {@code ChainedEngine} from the same edge list).
     * Mapper result {@link Iterable} expands to many next tasks, anything
     * else is a single next input; null elements are skipped.
     */
    @SuppressWarnings("unchecked")
    public static <I, O> Decorated<I, O> decorate(TaskType<I, O> type, List<NextEdge> edges) {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(edges, "edges");
        List<TaskLifecycle> hooks = new ArrayList<>(type.lifecycle());
        for (NextEdge edge : edges) {
            hooks.add(ChainTypes.hookFor(edge));
        }
        var decorated = new TaskType<>(type.id(), type.inputType(), type.resultType(), type.handler(),
                type.retryPolicy(), type.defaultTimeout(), hooks);
        return new Decorated<>(decorated, edges);
    }
}
