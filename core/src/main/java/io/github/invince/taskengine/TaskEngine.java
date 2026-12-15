package io.github.invince.taskengine;

import io.github.invince.taskengine.model.DeadLetterEntry;
import java.util.Collection;
import io.github.invince.taskengine.api.DrainResult;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.EngineStatus;
import io.github.invince.taskengine.api.Fork;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.TaskDispatcher;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.model.ForkSnapshot;
import io.github.invince.taskengine.model.OutboxEntry;
import io.github.invince.taskengine.model.WorkerKind;
import io.github.invince.taskengine.spi.EncodedResult;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

/** Engine facade: fork/submit/seal/join plus engine lifecycle. */
public interface TaskEngine extends TaskDispatcher, AutoCloseable {
    <R> Fork<R> fork(ForkOptions options);

    /** The engine's sole registered type, when it serves exactly one (facades: the entry stage's type). */
    default Optional<TaskType<?, ?>> soleType() {
        return Optional.empty();
    }

    /** Whether this engine serves the given type (facades delegate to their stages). */
    default boolean hasType(String typeId) {
        return false;
    }

    /** The registered type object for a type id, when this engine serves it. */
    default Optional<TaskType<?, ?>> findType(String typeId) {
        return Optional.empty();
    }

    /** Full snapshot of a fork hosted by this engine (chain join bookkeeping). */
    default ForkSnapshot snapshotFork(ForkId forkId) {
        throw new UnsupportedOperationException("snapshotFork is not supported by this TaskEngine implementation");
    }

    /** Decoded results recorded for a fork hosted by this engine, in sequence order. */
    default List<EncodedResult> forkResults(ForkId forkId) {
        throw new UnsupportedOperationException("forkResults is not supported by this TaskEngine implementation");
    }

    /** Cancel a fork hosted by this engine by id; false when already terminal/unknown. */
    default boolean cancelFork(ForkId forkId, String reason) {
        throw new UnsupportedOperationException("cancelFork is not supported by this TaskEngine implementation");
    }

    /** Pending outbox entries hosted by this engine (chain cancel/join bookkeeping). */
    default List<OutboxEntry> pollOutboxEntries(int limit) {
        return List.of();
    }

    /** Discard pending outbox entries hosted by this engine without delivering them. */
    default void discardOutboxEntries(Collection<String> entryIds) {
    }

    /** Extension item (cross-process fork recovery); not implemented in this release. */
    default Fork<?> attach(ForkId forkId) {
        throw new UnsupportedOperationException("attach is an extension item, not implemented in this release");
    }

    String name();

    EngineConfig config();

    void start();

    void pause();

    void resume();

    boolean isPaused();

    /** Irreversible drain-to-exit: no new claims or spawns, in-flight finishes, slots exit. */
    void retire();

    DrainResult drain(Duration timeout);

    boolean awaitQuiescence(Duration timeout);

    void requestWorker(WorkerKind kind);

    /**
     * Bind the single delivery target for user outbox notifications: entries
     * enqueued via {@code ctx.outbox()} by tasks on this engine (non-chain
     * entries) are delivered to {@code target} instead of this engine.
     * There is exactly one target — no per-type routing table. Chain
     * continuation routing is separate (see {@link #bindChainTarget}).
     * Assembly-time wiring; unbound engines deliver to themselves.
     */
    default void bindOutboxTarget(TaskEngine target) {
        throw new UnsupportedOperationException("outbox target binding is not supported by this TaskEngine implementation");
    }

    /** Internal chain routing: bind the next-stage target for one chain type. Not user API. */
    default void bindChainTarget(String typeId, TaskEngine target) {
        throw new UnsupportedOperationException("chain target binding is not supported by this TaskEngine implementation");
    }

    EngineStatus status();

    /** Oldest dead letters first, up to {@code limit} (read-only peek). */
    default List<DeadLetterEntry> listDeadLetters(int limit) {
        return List.of();
    }

    /**
     * Replays a dead letter as a fresh task in a new fork (docs/04 §3.4):
     * attempt cleared, deadline recomputed from the original window,
     * idempotency key derived from the original task id
     * ({@code dlq-replay:<taskId>}). The dead letter is removed once the
     * replay is submitted. Returns the new fork (already sealed).
     */
    default Fork<?> replayDeadLetter(io.github.invince.taskengine.model.TaskId taskId) {
        throw new UnsupportedOperationException("replayDeadLetter is not supported by this TaskEngine implementation");
    }

    /** Drops a dead letter, keeping the reason for audit ({@link #listDiscardedDeadLetters}). */
    default void discardDeadLetter(io.github.invince.taskengine.model.TaskId taskId, String reason) {
        throw new UnsupportedOperationException("discardDeadLetter is not supported by this TaskEngine implementation");
    }

    /** Dead letters dropped via {@link #discardDeadLetter} (with reasons), oldest first. */
    default List<io.github.invince.taskengine.model.DiscardedDeadLetter> listDiscardedDeadLetters(int limit) {
        return List.of();
    }

    void stop();

    @Override
    void close();
}
