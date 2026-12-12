package io.github.invince.taskengine.api;
import io.github.invince.taskengine.model.TaskId;

import java.time.Instant;

public record TaskResult<R>(
        TaskId taskId, String type, long sequence, int attempts,
        R value, Instant startedAt, Instant finishedAt) {}
