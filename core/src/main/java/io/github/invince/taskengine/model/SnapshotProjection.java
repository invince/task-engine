package io.github.invince.taskengine.model;
import io.github.invince.taskengine.api.Fork;

import java.util.Set;

/**
 * Which task records a snapshot should carry. Null task/key sets mean "all tasks";
 * empty sets mean "no task records". Fork head fields are always included.
 */
public record SnapshotProjection(
        Set<TaskId> tasks, Set<String> idempotencyKeys, boolean includeChildren) {

    public static SnapshotProjection forkOnly() {
        return new SnapshotProjection(Set.of(), Set.of(), false);
    }

    public static SnapshotProjection task(TaskId id) {
        return new SnapshotProjection(Set.of(id), Set.of(), false);
    }

    public static SnapshotProjection byIdempotencyKey(String key) {
        return new SnapshotProjection(Set.of(), key == null ? Set.of() : Set.of(key), false);
    }

    public static SnapshotProjection full() {
        return new SnapshotProjection(null, null, true);
    }
}
