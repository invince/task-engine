package io.github.invince.taskengine.engine;

import io.github.invince.taskengine.spi.EngineBackend;
import io.github.invince.taskengine.spi.NoOpWorkerBackendOps;
import io.github.invince.taskengine.spi.TaskBackendOps;
import io.github.invince.taskengine.spi.WorkerBackendOps;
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
