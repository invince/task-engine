package io.github.invince.taskengine.api;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * Per-task handle (PER_TASK result mode). The subscribe side is deferred;
 * the type is kept so the API surface does not change when it lands.
 */
public final class TaskHandle<O> {
    private final TaskRef ref;
    private final CompletableFuture<O> completion = new CompletableFuture<>();

    public TaskHandle(TaskRef ref) { this.ref = Objects.requireNonNull(ref, "ref"); }

    public TaskRef ref() { return ref; }

    public CompletableFuture<O> completion() { return completion; }
}
