package io.github.invince.taskengine.spi;

import io.github.invince.taskengine.model.OutboxEntry;
import io.github.invince.taskengine.model.Envelope;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.model.ForkSpec;
import io.github.invince.taskengine.model.ForkState;
import io.github.invince.taskengine.model.TaskError;
import io.github.invince.taskengine.model.TaskId;
import io.github.invince.taskengine.model.TaskState;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/** A precomputed atomic set of mutations; backends apply them all-or-nothing. */
public record TransitionPlan(
        ForkId fork,
        long expectedVersion,
        VersionGuard guard,
        boolean criticalWrite,
        long sequence,
        List<Mutation> mutations) {

    public TransitionPlan {
        Objects.requireNonNull(fork, "fork");
        guard = guard == null ? VersionGuard.REQUIRED : guard;
        mutations = mutations == null ? List.of() : List.copyOf(mutations);
    }

    public sealed interface Mutation {
        record CreateFork(ForkSpec spec) implements Mutation {}
        record Enqueue(Envelope envelope) implements Mutation {}
        record SetTask(TaskId task, TaskState state, int attempt, TaskError error,
                       Instant visibleAt, Instant finishedAt, String owner,
                       Instant startedAt, boolean cancelRequested) implements Mutation {}
        record ScheduleDelayed(Envelope envelope, Instant dueAt) implements Mutation {}
        record AppendResult(long sequence, TaskId task, Object result) implements Mutation {}
        record UpdateFork(ForkState state, long pendingDelta, long succeededDelta,
                          long failedDelta, long cancelledDelta, long submittedDelta,
                          long linksDelta, Instant settledAt) implements Mutation {}
        record WriteDeadLetter(Envelope envelope, TaskError error) implements Mutation {}
        record AppendOutbox(OutboxEntry entry) implements Mutation {}
        record LinkChild(ForkId child) implements Mutation {}
        record CancelSubtree(TaskError reason) implements Mutation {}
    }
}
