package io.github.invince.taskengine.spi;

import java.time.Instant;
import java.util.Objects;

/**
 * One observed lifecycle transition. Deliberately carries no payload/result
 * (monitoring must not become a second data store): ids, type, attempt,
 * timing and error classification only.
 *
 * <p>Idempotency key is {@code (queue, taskId, attempt, kind)} — a redelivered
 * attempt re-fires hooks, but backends must dedupe on this key so aggregates
 * never double-count. {@code durationNanos} is -1 when not applicable
 * (SUBMITTED/STARTED).
 */
public record MonitorEvent(
        String queue, String taskId, String forkId, String typeId,
        int attempt, MonitorEventKind kind,
        String errorType, String errorMessage,
        Instant occurredAt, Instant startedAt, long durationNanos) {

    public MonitorEvent {
        Objects.requireNonNull(queue, "queue");
        Objects.requireNonNull(taskId, "taskId");
        Objects.requireNonNull(typeId, "typeId");
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(occurredAt, "occurredAt");
        if (errorMessage != null && errorMessage.length() > 1024) {
            errorMessage = errorMessage.substring(0, 1024);
        }
    }

    public static MonitorEvent of(String queue, String taskId, String forkId, String typeId,
                                  int attempt, MonitorEventKind kind, Throwable error,
                                  Instant occurredAt, Instant startedAt, long durationNanos) {
        return new MonitorEvent(queue, taskId, forkId, typeId, attempt, kind,
                error == null ? null : error.getClass().getSimpleName(),
                error == null ? null : error.getMessage(),
                occurredAt, startedAt, durationNanos);
    }
}
