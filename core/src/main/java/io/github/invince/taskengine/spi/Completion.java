package io.github.invince.taskengine.spi;
import io.github.invince.taskengine.model.Delivery;

import java.util.Objects;

/**
 * Proof that a terminal/retry transition is durably recorded; completing it only
 * clears the delivery. STALE/CANCELLED outcomes applied nothing (or applied the
 * cancellation booking) and the caller should discard instead of complete.
 */
public record Completion(Delivery delivery, Outcome outcome) {
    public Completion { Objects.requireNonNull(delivery, "delivery"); }

    public enum Outcome { APPLIED, STALE, CANCELLED }

    public static Completion applied(Delivery delivery) { return new Completion(delivery, Outcome.APPLIED); }

    public static Completion stale(Delivery delivery) { return new Completion(delivery, Outcome.STALE); }

    public static Completion cancelled(Delivery delivery) { return new Completion(delivery, Outcome.CANCELLED); }

    public boolean applied() { return outcome == Outcome.APPLIED; }
}
