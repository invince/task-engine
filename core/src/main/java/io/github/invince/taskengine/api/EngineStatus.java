package io.github.invince.taskengine.api;
import io.github.invince.taskengine.model.BrokerStatus;

/** One engine's aggregate view for monitoring endpoints. */
public record EngineStatus(
        String name, String queue, BrokerStatus broker, long activeWorkers, boolean paused, boolean retiring) {}
