package io.github.invince.taskengine.spi;
import io.github.invince.taskengine.model.StopMode;

import java.util.List;

/** Externally-managed workers: provisioning is someone else's job. */
public final class NoOpWorkerBackendOps implements WorkerBackendOps {
    @Override public WorkerHandle spawn(WorkerSpec spec, Runnable workerMain) {
        throw new UnsupportedOperationException("worker provisioning is externally managed");
    }
    @Override public void stop(WorkerHandle handle, StopMode mode) {
        throw new UnsupportedOperationException("worker provisioning is externally managed");
    }
    @Override public List<WorkerInfo> list(WorkerQuery query) { return List.of(); }
    @Override public WorkerStats stats(String queue) { return new WorkerStats(queue, 0, 0, 0, 0); }
    @Override public WorkerBackendCapabilities capabilities() { return WorkerBackendCapabilities.none(); }
    @Override public void close() {}
}
