package io.github.invince.taskengine.engine;
import io.github.invince.taskengine.model.SpawnMode;

import io.github.invince.taskengine.model.BrokerStatus;
import io.github.invince.taskengine.model.SpawnRequest;
import io.github.invince.taskengine.model.StopMode;
import io.github.invince.taskengine.spi.WorkerBackendOps;
import io.github.invince.taskengine.spi.WorkerHandle;
import io.github.invince.taskengine.model.WorkerKind;
import io.github.invince.taskengine.spi.WorkerSpec;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Per-engine control policy: demand evaluation, spawn/stop decisions, exit
 * accounting and the quiescence latch. Provisioning execution is delegated
 * to WorkerBackendOps; the supervisor never talks to K8s/Redis directly.
 */
final class WorkerSupervisor {
    private static final Logger LOG = LoggerFactory.getLogger(WorkerSupervisor.class);

    /** Slot-exit reasons (WorkerLifecycle). */
    enum ExitReason { NORMAL, RETIRED, CRASHED }

    private record Slot(String consumerId, WorkerKind kind, WorkerHandle handle) {}

    private final EngineImpl engine;
    private final WorkerBackendOps workerOps;
    private final Map<String, Slot> slots = new ConcurrentHashMap<>();
    private final AtomicInteger slotSeq = new AtomicInteger();
    private final CompletableFuture<Void> quiescence = new CompletableFuture<>();
    private volatile boolean retiring;
    private volatile boolean stopping;

    WorkerSupervisor(EngineImpl engine, WorkerBackendOps workerOps) {
        this.engine = engine;
        this.workerOps = workerOps;
    }

    void start() {
        if (engine.config().spawnMode() == io.github.invince.taskengine.model.SpawnMode.EAGER) {
            synchronized (this) {
                int target = engine.config().maxSlots() < 0 ? 0 : engine.config().maxSlots();
                for (int i = 0; i < target; i++) spawnOneLocked(engine.config().defaultWorkerKind());
            }
        }
    }

    synchronized void evaluateDemand() {
        if (retiring || stopping || engine.isPaused()) { checkQuiescenceLocked(); return; }
        BrokerStatus status = safeStatus();
        long ready = status == null ? 0 : status.ready();
        long inFlight = engine.inFlightCount();
        WorkerKind kind = engine.config().defaultWorkerKind();
        int cap = engine.config().maxSlots();
        long desired;
        if (engine.config().spawnMode() == io.github.invince.taskengine.model.SpawnMode.EAGER) {
            desired = cap < 0 ? slots.size() : cap;
        } else if (ready == 0) {
            desired = kind == WorkerKind.PERMANENT ? slots.size() : 0;
        } else {
            desired = ready + inFlight;
        }
        if (cap >= 0) desired = Math.min(desired, cap);
        int deficit = (int) Math.min(Integer.MAX_VALUE, Math.max(0, desired - slots.size()));
        for (int i = 0; i < deficit; i++) {
            if (!spawnOneLocked(kind)) break;
        }
    }

    synchronized boolean requestWorker(WorkerKind kind) {
        if (retiring || stopping || engine.isPaused()) return false;
        int cap = engine.config().maxSlots();
        if (cap >= 0 && slots.size() >= cap) return false;
        return spawnOneLocked(kind);
    }

    private boolean spawnOneLocked(WorkerKind kind) {
        if (!workerOps.capabilities().canSpawn(kind)) {
            LOG.warn("worker backend cannot spawn kind={} (queue={})", kind, engine.config().queue());
            return false;
        }
        String consumerId = engine.instanceId() + "#" + slotSeq.incrementAndGet();
        Slot slot = new Slot(consumerId, kind, null);
        slots.put(consumerId, slot);
        WorkerSpec spec = new WorkerSpec(engine.config().queue(), kind, 1, consumerId,
                Map.of("iw2-queue", engine.config().queue()), Map.of("consumerId", consumerId));
        try {
            WorkerHandle handle = workerOps.spawn(spec, () -> engine.runWorkerLoop(consumerId, kind, this));
            // Slot is a record-ish holder; replace handle via new Slot if absent
            slots.put(consumerId, new Slot(consumerId, kind, handle));
            return true;
        } catch (RuntimeException e) {
            slots.remove(consumerId);
            LOG.warn("spawn failed kind={} queue={}", kind, engine.config().queue(), e);
            return false;
        }
    }

    void onWorkerExit(String consumerId, ExitReason reason) {
        synchronized (this) {
            slots.remove(consumerId);
            LOG.debug("worker exit consumer={} reason={} activeSlots={}", consumerId, reason, slots.size());
            if (retiring || stopping) {
                checkQuiescenceLocked();
            } else {
                evaluateDemandLockedInternal();
            }
        }
    }

    synchronized void retire() {
        retiring = true;
        checkQuiescenceLocked();
    }

    synchronized void stopAll(boolean abort) {
        stopping = true;
        List<WorkerHandle> handles = new ArrayList<>();
        for (Slot s : slots.values()) if (s.handle() != null) handles.add(s.handle());
        for (WorkerHandle h : handles) {
            try { workerOps.stop(h, abort ? StopMode.ABORT : StopMode.GRACEFUL); }
            catch (RuntimeException e) { LOG.warn("worker stop failed handle={}", h, e); }
        }
        checkQuiescenceLocked();
    }

    void checkQuiescence() {
        synchronized (this) { checkQuiescenceLocked(); }
    }

    private void evaluateDemandLockedInternal() { evaluateDemand(); }

    private void checkQuiescenceLocked() {
        if ((retiring || stopping) && slots.isEmpty() && engine.inFlightCount() == 0) {
            quiescence.complete(null);
        }
    }

    private BrokerStatus safeStatus() {
        try { return engine.broker().status(); }
        catch (RuntimeException e) { LOG.debug("broker status failed", e); return null; }
    }

    int activeCount() { return slots.size(); }

    boolean isRetiring() { return retiring; }

    boolean isStopping() { return stopping; }

    CompletableFuture<Void> quiescence() { return quiescence; }
}
