package io.github.invince.taskengine.lifecycle;

import io.github.invince.taskengine.api.TaskContext;
import io.github.invince.taskengine.api.TaskRef;

/**
 * Per-task lifecycle hooks, registered in code (never carried by the payload).
 * Default implementations are no-ops; the runtime isolates hook failures.
 */
public interface TaskLifecycle {
    /** Producer side, after a successful submit. Best-effort. */
    default void onSubmitted(TaskRef ref) {}

    /** Worker side, only on PROCEED, before the handler. Throwing fails the task. */
    default void beforeExecute(TaskContext ctx) {}

    default void onSuccess(TaskContext ctx, Object result) {}

    /**
     * Terminal outbox collection point (success path): runs after
     * {@link #onSuccess}, before the terminal plan is applied. Enqueue
     * must-deliver notifications here via {@code ctx.outbox()}; entries are
     * merged atomically into the succeed plan. Sending directly in a hook
     * (best-effort publish) has NO atomicity — use the outbox for anything
     * that must not be lost or duplicated across a crash. Unlike the other
     * hooks, exceptions here are NOT isolated: they fail the task (retry or
     * dead-letter per exception type), because the outbox entries are part
     * of the terminal plan and losing them silently would drop continuations.
     */
    default void onOutboxSuccess(TaskContext ctx, Object result) {}

    default void onRetry(TaskContext ctx, Throwable error, int nextAttempt) {}

    default void onFailure(TaskContext ctx, Throwable error) {}

    /**
     * Terminal outbox collection point (failure path): runs after
     * {@link #onFailure}, before the dead-letter plan is applied. See
     * {@link #onOutboxSuccess} for the atomicity contract.
     */
    default void onOutboxFailure(TaskContext ctx, Throwable error) {}

    default void onCancelled(TaskContext ctx) {}

    /** Runs last for every executed attempt, before the delivery is completed. */
    default void afterExecute(TaskContext ctx, TaskOutcome outcome) {}
}
