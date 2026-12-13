package io.github.invince.taskengine.conformance;

import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.spi.WorkerBackendCapabilities;
import io.github.invince.taskengine.spi.WorkerBackendOps;
import io.github.invince.taskengine.spi.WorkerHandle;
import io.github.invince.taskengine.spi.WorkerInfo;
import io.github.invince.taskengine.spi.WorkerQuery;
import io.github.invince.taskengine.spi.WorkerSpec;
import io.github.invince.taskengine.spi.WorkerStats;
import io.github.invince.taskengine.task.local.LocalTaskEngines;
import io.github.invince.taskengine.model.StopMode;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Control-plane reconciliation: a cluster worker that dies outside this JVM
 * never fires onWorkerExit, so the supervisor's periodic reconcile (against
 * workerOps.list()) must drop the dead slot and respawn to meet demand.
 * Fake backend: spawn records a handle, list() always reports nothing live
 * (as if the Job vanished), workerMain never runs.
 */
class WorkerReconcileIntegrationTest {

    static final class VanishingBackend implements WorkerBackendOps {
        final AtomicInteger spawns = new AtomicInteger();
        @Override public WorkerHandle spawn(WorkerSpec spec, Runnable workerMain) {
            return new WorkerHandle("vanished-" + spawns.incrementAndGet(), spec.kind(), spec.queue());
        }
        @Override public void stop(WorkerHandle h, StopMode mode) {}
        @Override public List<WorkerInfo> list(WorkerQuery q) { return List.of(); }
        @Override public WorkerStats stats(String queue) { return new WorkerStats(queue, 0, 0, 0, 0); }
        @Override public WorkerBackendCapabilities capabilities() { return WorkerBackendCapabilities.all(); }
        @Override public void close() {}
    }

    @Test
    void deadClusterWorkerSlotIsReconciledAndRespawned() throws Exception {
        var backend = new VanishingBackend();
        var type = TaskType.of("reconcile.it", String.class, String.class, (in, ctx) -> in);
        var config = EngineConfig.builder()
                .queue("reconcile-it-" + System.nanoTime()).role(Role.FULL)
                .spawnMode(SpawnMode.EAGER).concurrency(1)
                .claimTimeout(Duration.ofMillis(100)).visibilityTimeout(Duration.ofSeconds(5))
                .joinPollInterval(Duration.ofMillis(10)).build();
        var engine = LocalTaskEngines.local(config, HandlerRegistry.of(type), backend);
        engine.start();
        try {
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (System.nanoTime() < deadline && backend.spawns.get() < 2) {
                Thread.sleep(100);
            }
            assertTrue(backend.spawns.get() >= 2,
                    "reconcile should respawn after the vanished worker, spawns=" + backend.spawns.get());
        } finally {
            engine.close();
        }
    }
}
