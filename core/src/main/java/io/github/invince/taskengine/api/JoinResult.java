package io.github.invince.taskengine.api;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.model.JoinState;
import io.github.invince.taskengine.model.TaskId;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.function.Function;

/** Immutable snapshot returned by Fork.join. Repeatable while the fork is retained. */
public record JoinResult<R>(
        ForkId forkId,
        JoinState state,
        List<TaskResult<R>> results,
        List<TaskFailure> failures,
        List<TaskId> cancelled,
        long pending,
        Duration elapsed) {

    public JoinResult {
        Objects.requireNonNull(forkId, "forkId");
        Objects.requireNonNull(state, "state");
        results = results == null ? List.of() : List.copyOf(results);
        failures = failures == null ? List.of() : List.copyOf(failures);
        cancelled = cancelled == null ? List.of() : List.copyOf(cancelled);
    }

    public boolean succeeded() {
        return state == JoinState.COMPLETED && failures.isEmpty() && pending == 0;
    }

    public JoinResult<R> requireAllSucceeded() {
        if (!failures.isEmpty() || state == JoinState.TIMED_OUT || state == JoinState.EXPIRED) {
            throw new TaskFailedException("fork " + forkId + " did not fully succeed: state="
                    + state + ", failures=" + failures.size() + ", pending=" + pending);
        }
        return this;
    }

    public <T> T gather(Function<List<R>, T> merger) {
        Objects.requireNonNull(merger, "merger");
        return merger.apply(results.stream().map(TaskResult::value).toList());
    }
}
