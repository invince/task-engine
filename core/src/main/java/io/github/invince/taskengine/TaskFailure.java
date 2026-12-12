package io.github.invince.taskengine;

import java.time.Instant;

public record TaskFailure(
        TaskId taskId, String type, int attempts,
        TaskState state, TaskError error, Instant failedAt) {}
