package io.github.invince.taskengine.lifecycle;

import io.github.invince.taskengine.model.TaskId;
import io.github.invince.taskengine.model.TaskState;
import java.time.Instant;

/** Terminal (or retry-scheduled) outcome handed to afterExecute. */
public record TaskOutcome(
        TaskId taskId, String typeId, int attempt,
        TaskState state, Throwable error, Instant startedAt, Instant finishedAt) {}
