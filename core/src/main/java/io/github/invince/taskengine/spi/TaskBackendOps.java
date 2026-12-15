package io.github.invince.taskengine.spi;

import io.github.invince.taskengine.model.DeadLetterEntry;

import io.github.invince.taskengine.model.OutboxEntry;
import java.util.Collection;

import io.github.invince.taskengine.model.BrokerStatus;
import io.github.invince.taskengine.model.ClaimRequest;
import io.github.invince.taskengine.model.Delivery;
import io.github.invince.taskengine.model.Envelope;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.model.ForkSnapshot;
import io.github.invince.taskengine.model.NackAction;
import io.github.invince.taskengine.model.SnapshotProjection;
import io.github.invince.taskengine.model.Subscription;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;


/**
 * The single task-level backend SPI: storage and delivery primitives only.
 * All fork/task semantics live in core (the standard engine-package implementation); a backend
 * implementation only has to make {@link #apply} atomic and honoured.
 */
public interface TaskBackendOps extends AutoCloseable {

    TaskBackendCapabilities capabilities();

    /**
     * Startup configuration warnings evaluated against the engine's worker
     * concurrency ({@code maxSlots}, -1 = unbounded). Backends whose internal
     * resources are shared between workers, submitters and background loops
     * (e.g. a capped connection pool) should warn when the engine's configured
     * concurrency can starve them. Engine startup logs each warning; this
     * method must be cheap and must not connect to the backend.
     */
    default List<String> startupWarnings(int maxSlots) {
        return List.of();
    }

    // --- delivery (called via TaskBroker by worker loops) ---

    /**
     * Atomically takes the next deliverable envelope for {@code request.consumerId()}
     * and registers it in-flight under a lease. Blocks up to the request timeout
     * and returns {@code null} when nothing is deliverable in time. Priority lanes
     * (if any) are consulted in order HIGH, NORMAL, LOW. The returned
     * {@link Delivery} is the only valid handle for renew/ack/nack of that attempt.
     */
    Delivery claim(ClaimRequest request) throws InterruptedException;

    /**
     * Extends the lease of an in-flight delivery so it is not reclaimed while
     * its handler is still running. No-op for unknown/completed deliveries.
     */
    void renew(Delivery delivery);

    /**
     * Clears the delivery's in-flight registration. After ack the envelope is
     * never delivered again (under the normal fault model). Called for both
     * discard (skipped deliveries) and complete (recorded outcomes) paths.
     */
    void ack(Delivery delivery);

    /**
     * Rejects a delivery without a ledger transition: {@code RETRY} re-queues it
     * after a delay, {@code DEAD_LETTER} writes it to the dead-letter store.
     * The main worker path does not use nack (retries/failures go through the
     * ledger and then ack); it is a delivery-level fallback.
     */
    void nack(Delivery delivery, NackAction action);

    /** Queue counters for status/drain/metrics: ready, in-flight, delayed, dead-letter counts. */
    BrokerStatus status();

    /**
     * Oldest dead letters first, up to {@code limit}; read-only peek.
     * Default: no dead letters visible.
     */
    default List<DeadLetterEntry> listDeadLetters(int limit) {
        return List.of();
    }

    /** Removes the dead letter for {@code taskId}; true when one was present. Default: unsupported. */
    default boolean removeDeadLetter(io.github.invince.taskengine.model.TaskId taskId) {
        return false;
    }

    /**
     * Removes the dead letter and records the discard (with reason) for
     * audit; true when a letter was removed. Default: remove without record.
     */
    default boolean discardDeadLetter(DeadLetterEntry entry, String reason) {
        return removeDeadLetter(entry.envelope().taskId());
    }

    /** Discarded dead letters (with reasons), oldest first, up to {@code limit}. Default: none. */
    default List<io.github.invince.taskengine.model.DiscardedDeadLetter> listDiscardedDeadLetters(int limit) {
        return List.of();
    }

    /**
     * Pending outbox entries (oldest first, up to {@code limit}); non-destructive:
     * entries stay pending until {@link #markOutboxSent}. Default: no outbox support.
     */
    default List<OutboxEntry> pollOutbox(int limit) {
        return List.of();
    }

    /** Remove outbox entries after successful delivery to the notification task. Default: no-op. */
    default void markOutboxSent(Collection<String> entryIds) {
    }

    // --- ledger state (called via ForkLedger) ---

    /**
     * Reads a projected fork view: fork head fields (state, counters, version)
     * always, plus only the task records the projection asks for (transition
     * paths must not read the whole task table). An unknown fork returns a
     * version-0 OPEN shell, never {@code null}.
     */
    ForkSnapshot snapshot(ForkId fork, SnapshotProjection projection);

    /** Full snapshot (all task records + children); for status/join final assembly only. */
    default ForkSnapshot snapshot(ForkId fork) {
        return snapshot(fork, SnapshotProjection.full());
    }

    /**
     * Atomically applies one whole transition plan: either every mutation
     * lands or none does. When {@code plan.guard == REQUIRED} the fork version
     * must still equal {@code expectedVersion}, otherwise
     * {@link ConflictException} is thrown and nothing is applied. On success
     * the fork version increments by one. This is the only write path for
     * ledger state (submit counts + enqueue, terminal + result + settle,
     * retry copy, dead letter, link/cancel), which is what makes those
     * compound updates atomic.
     */
    ApplyResult apply(TransitionPlan plan) throws ConflictException;

    /**
     * Reads stored successful results strictly after {@code afterSequence},
     * ascending, up to {@code limit} entries. Used by join in pages; the
     * caller sorts/merges as needed.
     */
    List<EncodedResult> results(ForkId fork, long afterSequence, int limit);

    // --- queue fingerprint meta (startup contract handshake) ---

    /** The fingerprint persisted for this queue, if any (empty on first ever start). */
    default Optional<String> queueFingerprint() { return Optional.empty(); }

    /**
     * Persists the queue fingerprint. Returns true when stored (first write, or
     * a permitted monotonic-schema overwrite per the fingerprintWriter rules).
     */
    default boolean storeQueueFingerprint(String fingerprint, boolean overwriteIfNewerSchema) { return false; }

    // --- delayed scheduling + wakeup ---

    /**
     * Stores an envelope copy to become deliverable at {@code dueAt}
     * (explicit delayed submissions; retry copies normally travel inside
     * the onRetry plan instead). Promotion back to the ready queue is the
     * backend's scheduler loop; exactly-once promotion must hold even when
     * several nodes run it.
     */
    void schedule(Envelope envelope, Instant dueAt);

    /**
     * Subscribes to a wakeup channel (fork-settled, per-task settled, demand).
     * Best-effort only: messages may be lost when disconnected; correctness
     * never depends on delivery (polling fallbacks cover it).
     */
    default Subscription watch(String channel, Consumer<String> listener) { return Subscription.NOOP; }

    /** Publishes a best-effort wakeup event; implementations may no-op. */
    default void publish(String channel, String event) {}

    /** Releases backend resources (threads, connections). Idempotent. */
    @Override
    void close();
}
