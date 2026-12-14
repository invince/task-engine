package io.github.invince.taskengine.chain;

import io.github.invince.taskengine.api.FatalTaskException;
import io.github.invince.taskengine.api.TaskContext;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import java.util.Objects;
import java.util.function.Function;

/**
 * Internal terminal-hook factory for chain continuation edges: a hook
 * records the next stage as an outbox entry (mapped payload) in the same
 * atomic terminal plan; the source engine's relay then delivers it to the
 * engine bound for the next type (chain-internal routing, see {@code TaskEngine.bindChainTarget})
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
                ? failureContinuationHook(edge.nextType(), edge.failureMapper(), edge.maxFanOut())
                : continuationHook(edge.nextType(), edge.mapper(), edge.maxFanOut());
    }

    /** Success terminal hook with the default fan-out cap. */
    static TaskLifecycle continuationHook(TaskType<?, ?> nextType, Function<Object, ?> mapper) {
        return continuationHook(nextType, mapper, NextEdge.DEFAULT_MAX_FAN_OUT);
    }

    /** Success terminal hook recording one continuation entry per mapped input. */
    static TaskLifecycle continuationHook(TaskType<?, ?> nextType, Function<Object, ?> mapper, int maxFanOut) {
        Objects.requireNonNull(nextType, "nextType");
        Objects.requireNonNull(mapper, "mapper");
        return new TaskLifecycle() {
            @Override
            public void onOutboxSuccess(TaskContext ctx, Object result) {
                Object mapped;
                try {
                    mapped = mapper.apply(result);
                } catch (RuntimeException e) {
                    // Mappers are deterministic pure functions: a throw is a fatal
                    // stage failure (docs/12 §2/§14), not a retryable one. The
                    // exception propagates out of the hook (LifecycleChain no longer
                    // isolates onOutboxSuccess), so the stage task dead-letters and
                    // any onFailure edge converges the chain.
                    throw new FatalTaskException("chain mapper failed for " + nextType.id(), e);
                }
                enqueueMapped(ctx, nextType, mapped, maxFanOut);
            }
        };
    }

    /** Failure terminal hook: on dead-letter, record the follow-up entry in the same plan. */
    static TaskLifecycle failureContinuationHook(TaskType<?, ?> nextType,
                                                 Function<Throwable, ?> mapper, int maxFanOut) {
        Objects.requireNonNull(nextType, "nextType");
        Objects.requireNonNull(mapper, "mapper");
        return new TaskLifecycle() {
            @Override
            public void onOutboxFailure(TaskContext ctx, Throwable error) {
                // Over-limit expansion throws before enqueueing anything; the
                // failure-hook isolation in LifecycleChain logs it and the
                // dead-letter booking stands (compensation dropped, not partial).
                enqueueMapped(ctx, nextType, mapper.apply(error), maxFanOut);
            }
        };
    }

    /**
     * Enqueue the mapped continuation: {@link Iterable} expands to one task
     * per element (empty/null = no continuation), null elements are
     * skipped, anything else is a single next input. The fan-out is
     * materialised and checked against {@code maxFanOut} before anything
     * is enqueued: exceeding it fails as a mapper failure with no partial
     * fan-out recorded (docs/12 §9).
     */
    @SuppressWarnings("unchecked")
    private static void enqueueMapped(TaskContext ctx, TaskType<?, ?> nextType, Object mapped, int maxFanOut) {
        if (mapped instanceof Iterable<?> inputs) {
            java.util.List<Object> materialised = new java.util.ArrayList<>();
            for (Object input : inputs) {
                if (input != null) materialised.add(input);
            }
            if (maxFanOut > 0 && materialised.size() > maxFanOut) {
                throw new FatalTaskException("chain fan-out " + materialised.size()
                        + " exceeds maxFanOut=" + maxFanOut + " for " + nextType.id());
            }
            for (Object input : materialised) {
                ctx.outbox().enqueue((TaskType<Object, Object>) nextType, input);
            }
        } else if (mapped != null) {
            ctx.outbox().enqueue((TaskType<Object, Object>) nextType, mapped);
        }
    }
}
