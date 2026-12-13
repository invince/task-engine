package io.github.invince.taskengine.chain;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.TaskContext;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/**
 * Helpers to turn a plain TaskType into a chain stage: the returned copy
 * carries a terminal lifecycle hook that, on success, records the next
 * stage as an outbox entry (mapped payload) in the same atomic terminal
 * plan. The source engine's relay then delivers it to the engine bound for
 * the next type (see TaskEngine.bindOutboxTarget) — after apply,
 * at-least-once, entryId-deduplicated.
 */
public final class ChainTypes {
    private ChainTypes() {}

    /**
     * Success continuation: when {@code type} succeeds, enqueue {@code nextType}
     * on the engine registered as {@code targetQueue} with {@code mapper}
     * applied to this stage's result. Failure paths are untouched (dead-letter);
     * a failure branch can be added by composing further lifecycle hooks.
     */
    @SuppressWarnings("unchecked")
    public static <I, O, N> TaskType<I, O> continuesTo(TaskType<I, O> type,
                                                       TaskType<?, N> nextType,
                                                       Function<? super O, ?> mapper) {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(nextType, "nextType");
        Objects.requireNonNull(mapper, "mapper");
        var hook = new TaskLifecycle() {
            @Override
            public void onOutboxSuccess(TaskContext ctx, Object result) {
                Object nextInput = mapper.apply((O) result);
                ctx.outbox().enqueue((TaskType<Object, N>) nextType, nextInput);
            }
        };
        List<TaskLifecycle> hooks = new ArrayList<>(type.lifecycle());
        hooks.add(hook);
        return new TaskType<>(type.id(), type.inputType(), type.resultType(), type.handler(),
                type.retryPolicy(), type.defaultTimeout(), hooks);
    }

    /**
     * Failure continuation: when {@code type} dead-letters, enqueue
     * {@code nextType} on its bound engine with {@code mapper} applied to
     * the failure. The failed stage's own terminal state is unaffected —
     * this only records the follow-up entry in the same atomic plan.
     */
    @SuppressWarnings("unchecked")
    public static <I, O, N> TaskType<I, O> continuesOnFailureTo(TaskType<I, O> type,
                                                               TaskType<?, N> nextType,
                                                               Function<? super Throwable, ?> mapper) {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(nextType, "nextType");
        Objects.requireNonNull(mapper, "mapper");
        var hook = new TaskLifecycle() {
            @Override
            public void onOutboxFailure(TaskContext ctx, Throwable error) {
                Object nextInput = mapper.apply(error);
                ctx.outbox().enqueue((TaskType<Object, N>) nextType, nextInput);
            }
        };
        List<TaskLifecycle> hooks = new ArrayList<>(type.lifecycle());
        hooks.add(hook);
        return new TaskType<>(type.id(), type.inputType(), type.resultType(), type.handler(),
                type.retryPolicy(), type.defaultTimeout(), hooks);
    }

    /**
     * One-to-many continuation: mapper expands this stage's result into a
     * list of next-stage inputs; one entry is recorded per element (empty
     * or null list = no continuation). Each element becomes an independent
     * task on the target engine with its own retry/dead-letter lifecycle.
     * The 1:1 {@link #continuesTo} is the simplified special case.
     */
    @SuppressWarnings("unchecked")
    public static <I, O, N> TaskType<I, O> continuesToMany(TaskType<I, O> type,
                                                           TaskType<?, N> nextType,
                                                           Function<? super O, ? extends Iterable<?>> mapper) {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(nextType, "nextType");
        Objects.requireNonNull(mapper, "mapper");
        var hook = new TaskLifecycle() {
            @Override
            public void onOutboxSuccess(TaskContext ctx, Object result) {
                Iterable<?> inputs = mapper.apply((O) result);
                if (inputs == null) return;
                for (Object nextInput : inputs) {
                    if (nextInput == null) continue;
                    ctx.outbox().enqueue((TaskType<Object, N>) nextType, nextInput);
                }
            }
        };
        List<TaskLifecycle> hooks = new ArrayList<>(type.lifecycle());
        hooks.add(hook);
        return new TaskType<>(type.id(), type.inputType(), type.resultType(), type.handler(),
                type.retryPolicy(), type.defaultTimeout(), hooks);
    }

    /**
     * Build the decorated stage type from its outgoing edges: one terminal
     * hook per edge applies the edge mapper to this stage's result and
     * enqueues onto the bound target engine (binding is wired by
     * {@code ChainedEngine} from the same edge list — see {@link Stage}).
     * Mapper result {@link Iterable} expands to many next tasks, anything
     * else is a single next input; null elements are skipped.
     */
    /**
     * A stage type decorated with its outgoing edges, paired with the edge
     * list that produced it. Register {@link #type} in the stage engine and
     * declare the stage to ChainedEngine via {@link #toStage} — the edges
     * are mentioned exactly once, at decoration time.
     */
    public record Staged<I, O>(TaskType<I, O> type, List<NextEdge> edges) {
        public Staged {
            Objects.requireNonNull(type, "type");
            edges = List.copyOf(Objects.requireNonNull(edges, "edges"));
        }

        public Stage<I, O> toStage(TaskEngine engine) {
            return new Stage<>(engine, type, edges);
        }
    }

    /** Single-edge form: the common one-successor stage needs no list construction. */
    public static <I, O> Staged<I, O> stage(TaskType<I, O> type, NextEdge edge) {
        Objects.requireNonNull(edge, "edge");
        return stage(type, List.of(edge));
    }

    @SuppressWarnings("unchecked")
    public static <I, O> Staged<I, O> stage(TaskType<I, O> type, List<NextEdge> edges) {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(edges, "edges");
        List<TaskLifecycle> hooks = new ArrayList<>(type.lifecycle());
        for (NextEdge edge : edges) {
            hooks.add(continuationHook(edge.nextType(), edge.mapper()));
        }
        var decorated = new TaskType<>(type.id(), type.inputType(), type.resultType(), type.handler(),
                type.retryPolicy(), type.defaultTimeout(), hooks);
        return new Staged<>(decorated, edges);
    }

    /** Terminal hook recording one continuation entry per mapped input. */
    @SuppressWarnings("unchecked")
    static TaskLifecycle continuationHook(TaskType<?, ?> nextType, Function<Object, ?> mapper) {
        return new TaskLifecycle() {
            @Override
            public void onOutboxSuccess(TaskContext ctx, Object result) {
                Object mapped = mapper.apply(result);
                if (mapped instanceof Iterable<?> inputs) {
                    for (Object input : inputs) {
                        if (input != null) {
                            ctx.outbox().enqueue((TaskType<Object, Object>) nextType, input);
                        }
                    }
                } else if (mapped != null) {
                    ctx.outbox().enqueue((TaskType<Object, Object>) nextType, mapped);
                }
            }
        };
    }
}
