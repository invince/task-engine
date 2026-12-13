package io.github.invince.taskengine.model;

import java.time.Instant;
import java.util.Objects;

/** Read-only view of one dead-lettered task: the failed envelope, its terminal error, and when it was dead-lettered. */
public record DeadLetterEntry(Envelope envelope, TaskError error, Instant deadAt) {
    public DeadLetterEntry {
        Objects.requireNonNull(envelope, "envelope");
        Objects.requireNonNull(deadAt, "deadAt");
    }
}
