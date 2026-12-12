package io.github.invince.taskengine.api;
import io.github.invince.taskengine.model.TaskError;
import io.github.invince.taskengine.model.TaskId;
import io.github.invince.taskengine.model.TaskState;

import java.time.Instant;

public record TaskFailure(
        TaskId taskId, String type, int attempts,
        TaskState state, TaskError error, Instant failedAt) {}
