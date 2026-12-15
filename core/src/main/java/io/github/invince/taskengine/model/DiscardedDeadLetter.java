package io.github.invince.taskengine.model;

import java.time.Instant;
import java.util.Objects;

/** A dead letter deliberately dropped via {@code discardDeadLetter}, with the reason kept for audit. */
public record DiscardedDeadLetter(DeadLetterEntry entry, String reason, Instant discardedAt) {
    public DiscardedDeadLetter {
        Objects.requireNonNull(entry, "entry");
        Objects.requireNonNull(discardedAt, "discardedAt");
        reason = reason == null ? "" : reason;
    }
}
