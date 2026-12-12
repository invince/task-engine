package io.github.invince.taskengine;

public record WorkerStats(String queue, long desired, long actual, long starting, long running) {}
