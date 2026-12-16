package io.github.invince.taskengine.engine;

import java.util.Set;
import lombok.extern.slf4j.Slf4j;
import io.github.invince.taskengine.model.SpawnMode;

import io.github.invince.taskengine.model.BrokerStatus;
import io.github.invince.taskengine.model.StopMode;
import io.github.invince.taskengine.spi.WorkerBackendOps;
import io.github.invince.taskengine.spi.WorkerHandle;
import io.github.invince.taskengine.spi.WorkerInfo;
import io.github.invince.taskengine.spi.WorkerQuery;
import io.github.invince.taskengine.model.WorkerKind;
import io.github.invince.taskengine.spi.WorkerSpec;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.HashSet;
import io.github.invince.taskengine.model.WorkerState;

/**
 * Per-engine control policy: demand evaluation, spawn/stop decisions, exit
 * accounting and the quiescence latch. Provisioning execution is delegated
 * to WorkerBackendOps; the supervisor never talks to K8s/Redis directly.
 */
@Slf4j
final class WorkerSupervisor {

    /** Slot-exit reasons (WorkerLifecycle). */
    enum ExitReason { NORMAL, RETIRED, CRASHED }

    private record Slot(String consumerId, WorkerKind kind, WorkerHandle handle) {}

    private final EngineImpl engine;
    private final WorkerBackendOps workerOps;
    private final Map<String, Slot> slots = new ConcurrentHashMap<>();
    private final Set<String> stoppingConsumers = ConcurrentHashMap.newKeySet();
    private final AtomicInteger slotSeq = new AtomicInteger();
    private final CompletableFuture<Void> quiescence = new CompletableFuture<>();
    private volatile boolean retiring;
    private volatile boolean stopping;
    private ScheduledExecutorService reconciler;

    WorkerSupervisor(EngineImpl engine, WorkerBackendOps workerOps) {
        this.engine = engine;
        this.workerOps = workerOps;
    }

    void start() {
        startReconciler();
        if (engine.config().spawnMode() == SpawnMode.EAGER) {
            synchronized (this) {
                int target = engine.config().maxSlots() < 0 ? 0 : engine.config().maxSlots();
                for (int i = 0; i < target; i++) spawnOneLocked(engine.config().defaultWorkerKind());
            }
        } else {
            // LAZY engines also meet pre-existing queued/pending work at
            // start (submitted while down, by another process, or left in
            // the PEL by a dead consumer) — demand must be evaluated here,
            // not only on later submits.
            evaluateDemand();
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
        if (engine.config().spawnMode() == SpawnMode.EAGER) {
            desired = cap < 0 ? slots.size() : cap;
        } else if (ready == 0 && (status == null || status.inFlight() == 0)) {
            desired = kind == WorkerKind.PERMANENT ? slots.size() : 0;
        } else {
            // Broker-side pending (PEL entries owned by dead/foreign
            // consumers) also represents demand: a worker must exist to
            // reclaim it even when nothing is merely "ready".
            desired = ready + Math.max(inFlight, status == null ? 0 : status.inFlight());
        }
        if (cap >= 0) desired = Math.min(desired, cap);
        int deficit = (int) Math.min(Integer.MAX_VALUE, Math.max(0, desired - slots.size()));
        for (int i = 0; i < deficit; i++) {
            if (!spawnOneLocked(kind)) break;
        }
        int excess = slots.size() - (int) Math.min(Integer.MAX_VALUE, desired);
        if (excess > 0) recycleExcessLocked(kind, excess);
    }

    /** Stops surplus slots one by one (idle slots first); removal happens on their exit callback. */
    private void recycleExcessLocked(WorkerKind kind, int excess) {
        if (!workerOps.capabilities().canStop(kind)) {
            log.debug("desired decrease not executed: backend cannot stop kind={} queue={}",
                    kind, engine.config().queue());
            return;
        }
        List<Slot> candidates = new ArrayList<>(slots.values());
        candidates.sort((a, b) -> Boolean.compare(engine.isConsumerBusy(a.consumerId()),
                engine.isConsumerBusy(b.consumerId())));
        int stopped = 0;
        for (Slot slot : candidates) {
            if (stopped >= excess) break;
            if (slot.handle() == null || !stoppingConsumers.add(slot.consumerId())) continue;
            stopOneSlot(slot, StopMode.GRACEFUL);
            stopped++;
        }
    }

    /** True once a GRACEFUL stop was requested for this consumer (see Worker.shouldContinue). */
    boolean isStoppingConsumer(String consumerId) {
        return stoppingConsumers.contains(consumerId);
    }

    void stopOneSlot(Slot slot, StopMode mode) {
        try {
            workerOps.stop(slot.handle(), mode);
        } catch (RuntimeException e) {
            stoppingConsumers.remove(slot.consumerId());
            log.warn("worker stop failed handle={}", slot.handle(), e);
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
            log.warn("worker backend cannot spawn kind={} (queue={})", kind, engine.config().queue());
            return false;
        }
        String consumerId = engine.instanceId() + "#" + slotSeq.incrementAndGet();
        Slot slot = new Slot(consumerId, kind, null);
        slots.put(consumerId, slot);
        WorkerSpec spec = new WorkerSpec(engine.config().queue(), kind, 1, consumerId,
                Map.of("iw2-queue", engine.config().queue()), Map.of("consumerId", consumerId));
        try {
            WorkerHandle handle = workerOps.spawn(spec, () -> engine.runWorker(consumerId, kind, this));
            // Slot is a record-ish holder; replace handle via new Slot if absent
            slots.put(consumerId, new Slot(consumerId, kind, handle));
            return true;
        } catch (RuntimeException e) {
            slots.remove(consumerId);
            stoppingConsumers.remove(consumerId);
            log.warn("spawn failed kind={} queue={}", kind, engine.config().queue(), e);
            return false;
        }
    }

    void onWorkerExit(String consumerId, ExitReason reason) {
        synchronized (this) {
            slots.remove(consumerId);
            stoppingConsumers.remove(consumerId);
            log.debug("worker exit consumer={} reason={} activeSlots={}", consumerId, reason, slots.size());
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

    /**
     * Periodic backend-truth reconciliation. Local workers report their own
     * exit (onWorkerExit), but cluster workers (K8s Jobs) run in other
     * processes: if such a worker dies, this supervisor's in-process slot
     * table would otherwise keep the dead slot forever and never respawn.
     * Every 5s, slots whose handle is absent from workerOps.list() (or in a
     * terminal STOPPED/LOST state) are dropped and demand is re-evaluated.
     */
    private void startReconciler() {
        reconciler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "taskengine-reconciler-" + engine.config().queue());
            t.setDaemon(true);
            return t;
        });
        reconciler.scheduleWithFixedDelay(this::reconcileSafely, 5, 5, TimeUnit.SECONDS);
    }

    private void reconcileSafely() {
        try { reconcile(); } catch (Throwable t) { log.debug("worker reconcile failed queue={}", engine.config().queue(), t); }
    }

    synchronized void reconcile() {
        if (retiring || stopping) return;
        if (slots.isEmpty()) {
            // No slots tracked: still periodically discover work submitted
            // by other processes / left in the PEL (LAZY engines would
            // otherwise never spawn a first worker).
            evaluateDemandLockedInternal();
            return;
        }
        List<WorkerInfo> live;
        try {
            live = workerOps.list(new WorkerQuery(engine.config().queue(), null));
        } catch (RuntimeException e) {
            log.debug("worker list failed during reconcile queue={}", engine.config().queue(), e);
            return;
        }
        Set<String> liveIds = new HashSet<>();
        for (var info : live) {
            if (info.state() != WorkerState.STOPPED && info.state() != WorkerState.LOST) liveIds.add(info.workerId());
        }
        boolean removed = false;
        for (Slot slot : new ArrayList<>(slots.values())) {
            if (slot.handle() == null) continue; // spawn in flight; next pass sees it
            if (!liveIds.contains(slot.handle().id())) {
                slots.remove(slot.consumerId());
                stoppingConsumers.remove(slot.consumerId());
                removed = true;
                log.info("reconciled dead worker slot consumer={} handle={} queue={}",
                        slot.consumerId(), slot.handle().id(), engine.config().queue());
            }
        }
        if (removed) evaluateDemandLockedInternal();
    }

    synchronized void stopAll(boolean abort) {
        stopping = true;
        if (reconciler != null) reconciler.shutdownNow();
        List<WorkerHandle> handles = new ArrayList<>();
        for (Slot s : slots.values()) if (s.handle() != null) handles.add(s.handle());
        // Sweep backend-truth workers too: a slot may have been reconciled
        // away (e.g. its K8s Job transiently read LOST while its pod was
        // deleted/recreated) while the underlying worker (Job/pod) lives on.
        // Stopping only tracked slots would leak it forever.
        try {
            for (var info : workerOps.list(new WorkerQuery(engine.config().queue(), null))) {
                var handle = new WorkerHandle(info.workerId(), info.kind(), info.queue());
                if (handles.stream().noneMatch(h -> h.id().equals(handle.id()))) handles.add(handle);
            }
        } catch (RuntimeException e) {
            log.debug("worker sweep list failed during stopAll queue={}", engine.config().queue(), e);
        }
        for (WorkerHandle h : handles) {
            try { workerOps.stop(h, abort ? StopMode.ABORT : StopMode.GRACEFUL); }
            catch (RuntimeException e) { log.warn("worker stop failed handle={}", h, e); }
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
        catch (RuntimeException e) { log.debug("broker status failed", e); return null; }
    }

    int activeCount() { return slots.size(); }

    boolean isRetiring() { return retiring; }

    boolean isStopping() { return stopping; }

    CompletableFuture<Void> quiescence() { return quiescence; }
}
