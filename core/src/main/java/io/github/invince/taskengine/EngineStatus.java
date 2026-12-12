package io.github.invince.taskengine;

/** One engine's aggregate view for monitoring endpoints. */
public record EngineStatus(
        String name, String queue, BrokerStatus broker, long activeWorkers, boolean paused, boolean retiring) {}
