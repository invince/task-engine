package io.github.invince.taskengine;

import java.util.List;

/**
 * The worker-level backend SPI: provision and recycle worker units plus report
 * the actual worker population. Implementations: local (threads), Kubernetes
 * (Jobs / replicas), or no-op (externally managed).
 */
public interface WorkerBackendOps extends AutoCloseable {
    WorkerHandle spawn(WorkerSpec spec, Runnable workerMain);
    void stop(WorkerHandle handle, StopMode mode);
    List<WorkerInfo> list(WorkerQuery query);
    WorkerStats stats(String queue);
    WorkerBackendCapabilities capabilities();

    @Override
    void close();
}
