package io.github.invince.taskengine.api;

/** Counters reported when an engine drains. */
public record DrainResult(long queued, long inFlight, long delayed, long openForks) {
    public boolean drained() { return queued == 0 && inFlight == 0 && delayed == 0; }
}
