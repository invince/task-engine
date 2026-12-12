package io.github.invince.taskengine.engine;

import io.github.invince.taskengine.EngineBackend;
import io.github.invince.taskengine.NoOpWorkerBackendOps;
import io.github.invince.taskengine.TaskBackendOps;
import io.github.invince.taskengine.WorkerBackendOps;
import java.util.Objects;

/** Assembles the standard adapters over a concrete backend pair. */
public final class StandardEngineBackendFactory {
    public EngineBackend of(TaskBackendOps taskOps, WorkerBackendOps workerOps) {
        return new StandardAdapters.Backend(
                Objects.requireNonNull(taskOps, "taskOps"),
                Objects.requireNonNull(workerOps, "workerOps"));
    }

    public EngineBackend of(TaskBackendOps taskOps) {
        return of(taskOps, new NoOpWorkerBackendOps());
    }
}
