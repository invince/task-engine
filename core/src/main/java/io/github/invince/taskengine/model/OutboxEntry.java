package io.github.invince.taskengine.model;

import java.time.Instant;
import java.util.Objects;

/**
 * One pending notification persisted atomically with the source task's
 * terminal transition. The payload is pure data (same rule as Envelope);
 * entryId is the consumer-side idempotency key (at-least-once delivery).
 * Delivery target is resolved by the source engine's per-type outbox
 * the source engine's single outbox target (see TaskEngine.bindOutboxTarget), not carried by the entry.
 */
public record OutboxEntry(String entryId, TaskId sourceTask, ForkId sourceFork,
                          String typeId, Object payload, Instant createdAt, String chainId) {

    /** Entry without chain correlation (plain notification). */
    public OutboxEntry(String entryId, TaskId sourceTask, ForkId sourceFork,
                       String typeId, Object payload, Instant createdAt) {
        this(entryId, sourceTask, sourceFork, typeId, payload, createdAt, null);
    }
    public OutboxEntry {
        Objects.requireNonNull(entryId, "entryId");
        Objects.requireNonNull(sourceTask, "sourceTask");
        Objects.requireNonNull(sourceFork, "sourceFork");
        Objects.requireNonNull(typeId, "typeId");
        Objects.requireNonNull(createdAt, "createdAt");
    }
}
