package io.github.invince.taskengine.api;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.model.RouteDecision;
import io.github.invince.taskengine.model.TaskId;

import java.util.Objects;

/** Lightweight submit receipt. Sequence is the per-fork submission order. */
public record TaskRef(TaskId taskId, ForkId forkId, long sequence, String typeId, RouteDecision route) {
    public TaskRef {
        Objects.requireNonNull(taskId, "taskId");
        Objects.requireNonNull(forkId, "forkId");
    }

    public TaskRef(TaskId taskId, ForkId forkId, long sequence, String typeId) {
        this(taskId, forkId, sequence, typeId, null);
    }
}
