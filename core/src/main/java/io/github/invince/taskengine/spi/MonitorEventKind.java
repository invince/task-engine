package io.github.invince.taskengine.spi;

/** Lifecycle stages a {@link MonitorLifecycle} can emit. Terminal kinds carry a duration. */
public enum MonitorEventKind {
    SUBMITTED, STARTED, SUCCEEDED, RETRIED, FAILED, DEAD_LETTERED, CANCELLED;

    public boolean terminal() {
        return this == SUCCEEDED || this == FAILED || this == DEAD_LETTERED || this == CANCELLED;
    }
}
