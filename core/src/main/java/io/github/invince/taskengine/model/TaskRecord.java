package io.github.invince.taskengine.model;

import io.github.invince.taskengine.model.RouteDecision;

import java.time.Instant;

/** One task's ledger record inside its fork (state only, never the payload). */
public record TaskRecord(
        TaskId taskId, TaskState state, int attempt, long sequence,
        String typeId, String idempotencyKey,
        TaskError error, Instant visibleAt,
        String owner, Instant startedAt, Instant finishedAt, boolean cancelRequested,
        RouteDecision route) {}
