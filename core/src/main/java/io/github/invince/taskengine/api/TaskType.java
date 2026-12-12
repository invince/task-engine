package io.github.invince.taskengine.api;
import io.github.invince.taskengine.model.RetryPolicy;

import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * A registered task type: identity (typeId) + payload/result types + handler code
 * + default retry policy. The payload is pure data; the handler never travels.
 */
public final class TaskType<I, O> {
    private final String id;
    private final Class<I> inputType;
    private final Class<O> resultType;
    private final TaskHandler<I, O> handler;
    private final RetryPolicy retryPolicy;
    private final Duration defaultTimeout;
    private final List<TaskLifecycle> lifecycle;

    private TaskType(String id, Class<I> inputType, Class<O> resultType, TaskHandler<I, O> handler,
                     RetryPolicy retryPolicy, Duration defaultTimeout, List<TaskLifecycle> lifecycle) {
        this.id = Objects.requireNonNull(id, "id");
        this.inputType = Objects.requireNonNull(inputType, "inputType");
        this.resultType = Objects.requireNonNull(resultType, "resultType");
        this.handler = Objects.requireNonNull(handler, "handler");
        this.retryPolicy = retryPolicy;
        this.defaultTimeout = defaultTimeout;
        this.lifecycle = lifecycle == null ? List.of() : List.copyOf(lifecycle);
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

    public String id() { return id; }
    public Class<I> inputType() { return inputType; }
    public Class<O> resultType() { return resultType; }
    public TaskHandler<I, O> handler() { return handler; }
    /** Null means "fall back to the engine default". */
    public RetryPolicy retryPolicy() { return retryPolicy; }
    /** Null means no type-level default timeout. */
    public Duration defaultTimeout() { return defaultTimeout; }
    public List<TaskLifecycle> lifecycle() { return lifecycle; }
}
