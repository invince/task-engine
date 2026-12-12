package io.github.invince.taskengine.model;
import io.github.invince.taskengine.api.Priority;

import java.time.Duration;
import java.util.Objects;

public record ClaimRequest(String queue, String consumerId, Duration timeout, Priority priority) {
    public ClaimRequest {
        Objects.requireNonNull(queue, "queue");
        Objects.requireNonNull(consumerId, "consumerId");
        Objects.requireNonNull(timeout, "timeout");
        priority = priority == null ? Priority.NORMAL : priority;
    }
}
