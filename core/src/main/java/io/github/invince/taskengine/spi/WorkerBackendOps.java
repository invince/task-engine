package io.github.invince.taskengine.spi;

import io.github.invince.taskengine.model.StopMode;
import java.util.List;


/**
 * The worker-level backend SPI: provisions and recycles worker units and
 * reports the actual worker population. The supervisor (core) decides how
 * many workers are wanted; this interface only executes birth and death —
 * thread spawning locally, Job/replica management on Kubernetes.
 */
public interface WorkerBackendOps extends AutoCloseable {

    /**
     * Provisions {@code spec.count()} new worker units of {@code spec.kind()}
     * for {@code spec.queue()} and returns a handle to the first/primary one.
     * Must be idempotent for a repeated call with the same
     * {@code spec.idempotencyKey()} (returns the existing unit instead of
     * creating a duplicate). {@code workerMain} is the in-process entry point
     * for thread-based backends; cluster backends ignore it and instead start
     * the worker program described by {@code spec.config()}.
     */
    WorkerHandle spawn(WorkerSpec spec, Runnable workerMain);

    /**
     * Recycles one worker unit. {@code GRACEFUL} asks it to finish in-flight
     * work and exit; {@code ABORT} terminates it immediately (its in-flight
     * tasks are recovered via lease reclaim). Throws
     * {@link UnsupportedOperationException} for kinds the backend declares
     * as non-stoppable in its capabilities (e.g. Kubernetes permanent workers).
     */
    void stop(WorkerHandle handle, StopMode mode);

    /**
     * Lists currently existing worker units matching the query (queue and
     * optionally kind). This is the supervisor's source of truth for the
     * actual population during reconciliation; may be eventually consistent
     * on cluster backends.
     */
    List<WorkerInfo> list(WorkerQuery query);

    /** Aggregate counts for one queue: desired (as last told to the backend, if tracked), actual, starting, running. */
    WorkerStats stats(String queue);

    /** Per-kind spawn/stop capabilities, checked by the supervisor before issuing commands. */
    WorkerBackendCapabilities capabilities();

    /** Releases backend resources. Idempotent; does not implicitly kill already-provisioned workers. */
    @Override
    void close();
}
