package io.github.invince.taskengine.model;

import io.github.invince.taskengine.model.RouteDecision;
import io.github.invince.taskengine.api.Priority;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/**
 * Broker message for one attempt of one task. The payload object is data only;
 * backends encode it as they see fit. Retry policy and deadline are resolved at
 * submit time and travel with the envelope.
 */
public record Envelope(
        TaskId taskId,
        ForkId forkId,
        String typeId,
        long sequence,
        int attempt,
        Object payload,
        RetryPolicy retryPolicy,
        String idempotencyKey,
        Priority priority,
        Instant deadline,
        Map<String, String> tags,
        Instant submittedAt,
        String traceparent,
        RouteDecision route) {

    public Envelope {
        Objects.requireNonNull(taskId, "taskId");
        Objects.requireNonNull(forkId, "forkId");
        Objects.requireNonNull(typeId, "typeId");
        tags = tags == null ? Map.of() : Map.copyOf(tags);
    }

    public Envelope withSequence(long newSequence) {
        return new Envelope(taskId, forkId, typeId, newSequence, attempt, payload,
                retryPolicy, idempotencyKey, priority, deadline, tags, submittedAt, traceparent, route);
    }

    public Envelope withAttempt(int newAttempt) {
        return new Envelope(taskId, forkId, typeId, sequence, newAttempt, payload,
                retryPolicy, idempotencyKey, priority, deadline, tags, submittedAt, traceparent, route);
    }
}
