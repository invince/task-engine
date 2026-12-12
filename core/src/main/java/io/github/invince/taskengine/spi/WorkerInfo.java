package io.github.invince.taskengine.spi;
import io.github.invince.taskengine.model.WorkerKind;
import io.github.invince.taskengine.model.WorkerState;

import java.time.Instant;
import java.util.Map;

public record WorkerInfo(
        String workerId, WorkerKind kind, String queue,
        WorkerState state, Instant startedAt, Map<String, String> attributes) {
    public WorkerInfo {
        attributes = attributes == null ? Map.of() : Map.copyOf(attributes);
    }
}
