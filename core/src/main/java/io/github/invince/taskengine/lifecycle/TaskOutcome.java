package io.github.invince.taskengine.lifecycle;

import io.github.invince.taskengine.TaskId;
import io.github.invince.taskengine.TaskState;
import java.time.Instant;

/** Terminal (or retry-scheduled) outcome handed to afterExecute. */
public record TaskOutcome(
        TaskId taskId, String typeId, int attempt,
        TaskState state, Throwable error, Instant startedAt, Instant finishedAt) {}
