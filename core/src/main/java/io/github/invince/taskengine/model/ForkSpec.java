package io.github.invince.taskengine.model;

import java.time.Duration;
import java.util.Map;

/** Immutable fork creation parameters persisted with the fork record. */
public record ForkSpec(
        ForkId forkId, String name, ResultMode resultMode,
        Duration retention, int maxTasks, Map<String, String> tags) {}
