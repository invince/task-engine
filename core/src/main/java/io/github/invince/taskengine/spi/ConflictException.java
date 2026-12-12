package io.github.invince.taskengine.spi;

/** Optimistic-concurrency failure: expectedVersion no longer matches. Caller recomputes. */
public class ConflictException extends RuntimeException {
    public ConflictException(String message) { super(message); }
}
