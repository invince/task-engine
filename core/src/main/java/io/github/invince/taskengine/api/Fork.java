package io.github.invince.taskengine.api;
import io.github.invince.taskengine.model.ForkId;

import java.time.Duration;

/** One fork/join batch scope: submit, seal, join, cancel. */
public interface Fork<R> extends AutoCloseable {
    ForkId id();

    <I, O extends R> TaskRef submit(TaskType<I, O> type, I input);

    <I, O extends R> TaskRef submit(TaskType<I, O> type, I input, TaskOptions options);

    /** PER_TASK mode only; the subscribe side is deferred (throws until enabled). */
    <I, O extends R> TaskHandle<O> submitTracked(TaskType<I, O> type, I input);

    /** Structured link is an extension item; not implemented in this release. */
    void link(Fork<?> child);

    void seal();

    JoinResult<R> join(Duration timeout);

    JoinResult<R> join(Duration timeout, JoinOptions options);

    ForkStatus status();

    void cancel();

    /** Seal only; does not block. */
    @Override
    void close();
}
