package io.github.invince.taskengine.model;
import io.github.invince.taskengine.spi.TaskBackendOps;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Immutable fork view returned by TaskBackendOps.snapshot. Unknown fork = version 0 OPEN shell. */
public record ForkSnapshot(
        ForkId forkId, long version, ForkState state,
        long submitted, long pending, long succeeded, long failed, long cancelled, long links,
        long nextSequence, int maxTasks, ResultMode resultMode,
        Instant createdAt, Instant settledAt, ForkId parent,
        Map<TaskId, TaskRecord> tasks,
        Set<ForkId> children) {

    public ForkSnapshot {
        Objects.requireNonNull(forkId, "forkId");
        tasks = tasks == null ? Map.of() : Map.copyOf(tasks);
        children = children == null ? Set.of() : Set.copyOf(children);
    }

    public static ForkSnapshot empty(ForkId forkId) {
        return new ForkSnapshot(forkId, 0, ForkState.OPEN, 0, 0, 0, 0, 0, 0, 0,
                Integer.MAX_VALUE, ResultMode.AGGREGATE, null, null, null, Map.of(), Set.of());
    }

    public TaskRecord task(TaskId id) { return tasks.get(id); }

    public TaskRecord byIdempotencyKey(String key) {
        if (key == null) return null;
        for (TaskRecord t : tasks.values()) {
            if (key.equals(t.idempotencyKey())) return t;
        }
        return null;
    }
}
