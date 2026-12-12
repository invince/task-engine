package io.github.invince.taskengine.spi;
import io.github.invince.taskengine.model.WorkerKind;

import java.util.Map;

/** Provisioning request as pure data (image/command/config for cluster backends). */
public record WorkerSpec(
        String queue, WorkerKind kind, int count,
        String idempotencyKey, Map<String, String> labels, Map<String, String> config) {
    public WorkerSpec {
        labels = labels == null ? Map.of() : Map.copyOf(labels);
        config = config == null ? Map.of() : Map.copyOf(config);
    }
}
