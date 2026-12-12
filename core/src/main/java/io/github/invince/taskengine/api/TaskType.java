package io.github.invince.taskengine.api;

import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import io.github.invince.taskengine.model.RetryPolicy;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * A registered task type: identity (typeId) + payload/result types + handler code
 * + default retry policy. The payload is pure data; the handler never travels.
 * Prefer the {@link #of} factory; the canonical constructor is public by record necessity.
 */
public record TaskType<I, O>(
        String id,
        Class<I> inputType,
        Class<O> resultType,
        TaskHandler<I, O> handler,
        RetryPolicy retryPolicy,
        Duration defaultTimeout,
        List<TaskLifecycle> lifecycle) {

    public TaskType {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(inputType, "inputType");
        Objects.requireNonNull(resultType, "resultType");
        Objects.requireNonNull(handler, "handler");
        lifecycle = lifecycle == null ? List.of() : List.copyOf(lifecycle);
    }

    public static <I, O> TaskType<I, O> of(String id, Class<I> inputType, Class<O> resultType,
                                           TaskHandler<I, O> handler) {
        return new TaskType<>(id, inputType, resultType, handler, null, null, List.of());
    }

    public TaskType<I, O> withRetry(RetryPolicy policy) {
        return new TaskType<>(id, inputType, resultType, handler,
                Objects.requireNonNull(policy, "policy"), defaultTimeout, lifecycle);
    }

    public TaskType<I, O> withTimeout(Duration timeout) {
        return new TaskType<>(id, inputType, resultType, handler, retryPolicy,
                Objects.requireNonNull(timeout, "timeout"), lifecycle);
    }

    public TaskType<I, O> withLifecycle(TaskLifecycle... hooks) {
        return new TaskType<>(id, inputType, resultType, handler, retryPolicy, defaultTimeout,
                List.of(hooks));
    }
}
