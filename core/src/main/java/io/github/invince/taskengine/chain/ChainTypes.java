package io.github.invince.taskengine.chain;

import io.github.invince.taskengine.api.TaskContext;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import java.util.Objects;
import java.util.function.Function;

/**
 * Internal terminal-hook factory for chain continuation edges: a hook
 * records the next stage as an outbox entry (mapped payload) in the same
 * atomic terminal plan; the source engine's relay then delivers it to the
 * engine bound for the next type (see {@code TaskEngine.bindOutboxTarget})
 * — after apply, at-least-once, entryId-deduplicated.
 *
 * <p>Package-private on purpose: the public entry points are the
 * integrated {@code ChainedEngine.Builder.stage(...)} declarations and
 * {@link Stage#decorate} for pre-built engines. User code never needs to
 * assemble these hooks by hand.
 */
final class ChainTypes {
    private ChainTypes() {}

    /** Hook for one outgoing edge: failure edges hook dead-letter, the rest success. */
    static TaskLifecycle hookFor(NextEdge edge) {
        Objects.requireNonNull(edge, "edge");
        return edge.failureMapper() != null
                ? failureContinuationHook(edge.nextType(), edge.failureMapper())
                : continuationHook(edge.nextType(), edge.mapper());
    }

    /** Success terminal hook recording one continuation entry per mapped input. */
    static TaskLifecycle continuationHook(TaskType<?, ?> nextType, Function<Object, ?> mapper) {
        Objects.requireNonNull(nextType, "nextType");
        Objects.requireNonNull(mapper, "mapper");
        return new TaskLifecycle() {
            @Override
            public void onOutboxSuccess(TaskContext ctx, Object result) {
                enqueueMapped(ctx, nextType, mapper.apply(result));
            }
        };
    }

    /** Failure terminal hook: on dead-letter, record the follow-up entry in the same plan. */
    static TaskLifecycle failureContinuationHook(TaskType<?, ?> nextType,
                                                 Function<Throwable, ?> mapper) {
        Objects.requireNonNull(nextType, "nextType");
        Objects.requireNonNull(mapper, "mapper");
        return new TaskLifecycle() {
            @Override
            public void onOutboxFailure(TaskContext ctx, Throwable error) {
                enqueueMapped(ctx, nextType, mapper.apply(error));
            }
        };
    }

    /**
     * Enqueue the mapped continuation: {@link Iterable} expands to one task
     * per element (empty/null = no continuation), null elements are
     * skipped, anything else is a single next input.
     */
    @SuppressWarnings("unchecked")
    private static void enqueueMapped(TaskContext ctx, TaskType<?, ?> nextType, Object mapped) {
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
}
