package io.github.invince.taskengine.spi;
import io.github.invince.taskengine.model.WorkerKind;

/** Per-kind provisioning capabilities, checked by the supervisor before issuing commands. */
public record WorkerBackendCapabilities(
        boolean permanentSpawn, boolean permanentStop,
        boolean oneshotSpawn, boolean oneshotStop) {

    public static WorkerBackendCapabilities all() {
        return new WorkerBackendCapabilities(true, true, true, true);
    }

    public static WorkerBackendCapabilities none() {
        return new WorkerBackendCapabilities(false, false, false, false);
    }

    public boolean canSpawn(WorkerKind kind) {
        return kind == WorkerKind.PERMANENT ? permanentSpawn : oneshotSpawn;
    }

    public boolean canStop(WorkerKind kind) {
        return kind == WorkerKind.PERMANENT ? permanentStop : oneshotStop;
    }
}
