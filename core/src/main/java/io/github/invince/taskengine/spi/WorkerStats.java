package io.github.invince.taskengine.spi;

public record WorkerStats(String queue, long desired, long actual, long starting, long running) {}
