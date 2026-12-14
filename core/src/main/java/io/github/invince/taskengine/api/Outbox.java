package io.github.invince.taskengine.api;

/**
 * Same-engine transactional outbox collector, obtained from
 * {@link TaskContext#outbox()} during handler or terminal-hook execution.
 *
 * <p>Enqueued notifications are NOT sent immediately: they are merged into
 * the source task's terminal TransitionPlan and persisted atomically with
 * the terminal state (local lock / Redis Lua). A relay inside the engine
 * then delivers each entry as a notification task of the given type.
 * Delivery is at-least-once: consumers must deduplicate on the entryId
 * carried in the notification task's tags ({@code outbox.entryId}) and
 * idempotency key.
 *
 * <p>Entries collected during an attempt that ends in retry or
 * cancellation are discarded; the handler re-runs and re-enqueues.
 */
public interface Outbox {
    /**
     * Record a notification for atomic persistence with this task's terminal
     * state. Delivery target is the source engine's bound outbox engine for
     * the source engine's single bound outbox target (see
     * {@code TaskEngine.bindOutboxTarget}), or the source engine itself
     * when no target is bound.
     */
    <I, O> void enqueue(TaskType<I, O> type, I input);
}
