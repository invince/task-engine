package io.github.invince.taskengine.spi;

import io.github.invince.taskengine.model.OutboxEntry;
import io.github.invince.taskengine.api.ForkClosedException;
import io.github.invince.taskengine.model.Delivery;
import io.github.invince.taskengine.model.Envelope;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.model.ForkSnapshot;
import io.github.invince.taskengine.model.ForkSpec;
import io.github.invince.taskengine.model.Subscription;
import io.github.invince.taskengine.model.TaskError;
import io.github.invince.taskengine.model.TaskId;

import java.time.Instant;
import java.util.List;

/** Authoritative fork/task state machine (standard implementation in engine package). */
public interface ForkLedger {
    void createOrGet(ForkId id, ForkSpec spec);

    SubmitOutcome onSubmit(ForkId fork, Envelope envelope) throws ForkClosedException;
    StartDecision onStart(Delivery delivery);
    Completion onSucceed(Delivery delivery, Object result);
    Completion onRetry(Delivery delivery, TaskError error, Instant dueAt);
    Completion onFail(Delivery delivery, TaskError error);

    /** Succeed with outbox entries merged atomically into the terminal plan. */
    default Completion onSucceed(Delivery delivery, Object result,
                                 List<OutboxEntry> outbox) {
        return onSucceed(delivery, result);
    }

    /** Fail (dead-letter) with outbox entries merged atomically into the terminal plan. */
    default Completion onFail(Delivery delivery, TaskError error,
                              List<OutboxEntry> outbox) {
        return onFail(delivery, error);
    }
    void onCancelTask(ForkId fork, TaskId task, TaskError reason);

    boolean seal(ForkId fork);
    boolean cancel(ForkId fork, TaskError reason);
    void link(ForkId parent, ForkId child);

    ForkSnapshot snapshot(ForkId fork);

    /** Projected snapshot (forkOnly for pollers that only need head fields). */
    default ForkSnapshot snapshot(ForkId fork, io.github.invince.taskengine.model.SnapshotProjection projection) {
        return snapshot(fork);
    }
    List<EncodedResult> results(ForkId fork, long afterSequence, int limit);
    Subscription subscribe(ForkId fork, Runnable onSettled);

    enum StartDecision { PROCEED, SKIP_TERMINAL, SKIP_STALE, SKIP_CANCELLED }

    /** Result of a submit: the assigned (or pre-existing, deduplicated) task identity. */
    record SubmitOutcome(TaskId taskId, long sequence, boolean deduplicated) {}
}
