package io.github.invince.taskengine.spi;

import java.time.Instant;
import java.util.List;

/**
 * Third backend SPI (after {@code TaskBackendOps} / {@code WorkerBackendOps}):
 * persistence + query for monitoring events emitted by
 * {@code MonitorLifecycle} hooks.
 *
 * <p>Unlike the other two SPIs this is <b>observational</b>: it is never on
 * the correctness path. Core's {@code LifecycleChain} already isolates hook
 * failures, and implementations must likewise never throw into a hook in a
 * way that changes task outcome — {@code record} failures are swallowed by
 * {@code MonitorLifecycle}. Events may be lost on crash (like any hook);
 * the ledger remains the source of truth, this store is its queryable copy.
 *
 * <p>{@code record} must be idempotent on
 * {@code (queue, taskId, attempt, kind)} and cheap enough to call from a
 * worker thread (batching/queueing inside the implementation is allowed,
 * but then {@code list/snapshot} consistency is only eventual — say so in
 * the implementation's javadoc).
 */
public interface MonitorBackendOps extends AutoCloseable {

    /** Persist one event; duplicate idempotency keys are ignored. */
    void record(MonitorEvent event);

    /** Newest-first events matching the query. */
    List<MonitorEvent> list(MonitorQuery query);

    /** Aggregate counts/durations for {@code queue} at/after {@code since}. */
    MonitorSnapshot snapshot(String queue, Instant since);

    /** Drops events for {@code queue} older than {@code before}; returns rows removed. Default: unsupported. */
    default long purge(String queue, Instant before) {
        return 0;
    }

    @Override
    void close();
}
