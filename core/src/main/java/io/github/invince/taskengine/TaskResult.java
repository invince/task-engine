package io.github.invince.taskengine;

import java.time.Instant;

public record TaskResult<R>(
        TaskId taskId, String type, long sequence, int attempts,
        R value, Instant startedAt, Instant finishedAt) {}
