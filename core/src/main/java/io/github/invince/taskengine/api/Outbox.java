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
    /** Deliver on the same engine (the notification type must be registered there). */
    <I, O> void enqueue(TaskType<I, O> type, I input);

    /**
     * Deliver on the engine registered under {@code targetQueue} in the
     * EngineManager (register engines under their queue name). Entry still
     * persists atomically with the source task's terminal state.
     */
    <I, O> void enqueue(String targetQueue, TaskType<I, O> type, I input);
}
