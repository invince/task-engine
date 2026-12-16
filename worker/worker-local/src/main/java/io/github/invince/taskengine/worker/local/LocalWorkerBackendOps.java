package io.github.invince.taskengine.worker.local;

import io.github.invince.taskengine.model.StopMode;
import io.github.invince.taskengine.spi.WorkerBackendCapabilities;
import io.github.invince.taskengine.spi.WorkerBackendOps;
import io.github.invince.taskengine.spi.WorkerHandle;
import io.github.invince.taskengine.spi.WorkerInfo;
import io.github.invince.taskengine.model.WorkerKind;
import io.github.invince.taskengine.spi.WorkerQuery;
import io.github.invince.taskengine.spi.WorkerSpec;
import io.github.invince.taskengine.model.WorkerState;
import io.github.invince.taskengine.spi.WorkerStats;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Thread-backed worker provisioning for single-JVM deployments.
 * spawn() starts virtual threads running the supplied worker main;
 * registration is removed automatically when a thread finishes.
 */
public final class LocalWorkerBackendOps implements WorkerBackendOps {

    private record Entry(WorkerHandle handle, WorkerSpec spec, Thread thread, Instant startedAt) {}

    private final Map<String, Entry> byIdempotencyKey = new ConcurrentHashMap<>();
    private final Map<String, Entry> byId = new ConcurrentHashMap<>();

    @Override
    public WorkerHandle spawn(WorkerSpec spec, Runnable workerMain) {
        String idem = spec.idempotencyKey();
        if (idem != null) {
            Entry existing = byIdempotencyKey.get(idem);
            if (existing != null && existing.thread().isAlive()) return existing.handle();
        }
        WorkerHandle handle = new WorkerHandle(UUID.randomUUID().toString(), spec.kind(), spec.queue());
        Thread thread = Thread.ofVirtual()
                .name("taskengine-worker-" + handle.id().substring(0, 8))
                .start(() -> {
                    try { workerMain.run(); }
                    finally {
                        byId.remove(handle.id());
                        if (idem != null) byIdempotencyKey.remove(idem, byId.get(handle.id()));
                    }
                });
        Entry entry = new Entry(handle, spec, thread, Instant.now());
        byId.put(handle.id(), entry);
        if (idem != null) byIdempotencyKey.put(idem, entry);
        return handle;
    }

    @Override
    public void stop(WorkerHandle handle, StopMode mode) {
        Entry e = byId.get(handle.id());
        if (e == null) return;
        // GRACEFUL must not interrupt: an interrupt lands inside in-flight Redis
        // I/O and aborts the delivery (left unacked in the PEL until reclaim).
        // The supervisor marks the slot stopping, and the worker loop exits at
        // its next boundary after finishing the current delivery.
        if (mode == StopMode.ABORT) e.thread().interrupt();
    }

    @Override
    public List<WorkerInfo> list(WorkerQuery query) {
        return byId.values().stream()
                .filter(e -> e.thread().isAlive())
                .filter(e -> query.queue() == null || query.queue().equals(e.spec().queue()))
                .filter(e -> query.kind() == null || query.kind() == e.spec().kind())
                .map(e -> new WorkerInfo(e.handle().id(), e.spec().kind(), e.spec().queue(),
                        WorkerState.RUNNING, e.startedAt(), e.spec().config()))
                .toList();
    }

    @Override
    public WorkerStats stats(String queue) {
        long running = byId.values().stream()
                .filter(e -> e.thread().isAlive() && queue.equals(e.spec().queue()))
                .count();
        return new WorkerStats(queue, running, running, 0, running);
    }

    @Override
    public WorkerBackendCapabilities capabilities() {
        return WorkerBackendCapabilities.all();
    }

    @Override
    public void close() {
        for (Entry e : byId.values()) e.thread().interrupt();
    }
}
