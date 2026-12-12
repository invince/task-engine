package io.github.invince.taskengine.model;

import java.util.Objects;

/** One physical delivery of an envelope to a worker. */
public record Delivery(Envelope envelope, String deliveryId, int deliveryCount, String consumerId) {
    public Delivery {
        Objects.requireNonNull(envelope, "envelope");
        Objects.requireNonNull(deliveryId, "deliveryId");
    }

    /** Effective attempt for fencing: the newer of envelope attempt and delivery count. */
    public int effectiveAttempt() {
        return Math.max(envelope.attempt(), deliveryCount);
    }
}
