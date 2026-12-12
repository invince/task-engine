package io.github.invince.taskengine.model;

import java.util.Objects;

public record SpawnRequest(WorkerKind kind, SpawnReason reason) {
    public SpawnRequest {
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(reason, "reason");
    }

    public static SpawnRequest engineStart(WorkerKind kind) {
        return new SpawnRequest(kind, SpawnReason.ENGINE_START);
    }

    public static SpawnRequest demand(WorkerKind kind) {
        return new SpawnRequest(kind, SpawnReason.DEMAND_SIGNAL);
    }

    public static SpawnRequest jobBootstrap(WorkerKind kind) {
        return new SpawnRequest(kind, SpawnReason.JOB_BOOTSTRAP);
    }
}
