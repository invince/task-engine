package io.github.invince.taskengine.worker.local;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.model.StopMode;
import io.github.invince.taskengine.model.WorkerKind;
import io.github.invince.taskengine.spi.WorkerQuery;
import io.github.invince.taskengine.model.WorkerState;
import io.github.invince.taskengine.spi.WorkerSpec;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class LocalWorkerBackendOpsTest {

    private WorkerSpec spec(String idem) {
        return new WorkerSpec("q1", WorkerKind.PERMANENT, 1, idem, Map.of(), Map.of());
    }

    @Test
    void spawnIsIdempotentByKey() throws Exception {
        var ops = new LocalWorkerBackendOps();
        CountDownLatch never = new CountDownLatch(1);
        Runnable body = () -> {
            try { never.await(10, TimeUnit.SECONDS); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        };
        var h1 = ops.spawn(spec("k1"), body);
        var h2 = ops.spawn(spec("k1"), body);
        assertEquals(h1, h2);
        assertEquals(1, ops.list(new WorkerQuery("q1", null)).size());
        ops.stop(h1, StopMode.GRACEFUL);
        never.countDown();
        ops.close();
    }

    @Test
    void stopInterruptsWorkerAndListDrains() throws Exception {
        var ops = new LocalWorkerBackendOps();
        CountDownLatch started = new CountDownLatch(1);
        var h = ops.spawn(spec("k2"), () -> {
            started.countDown();
            try { Thread.sleep(60_000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        });
        assertTrue(started.await(5, TimeUnit.SECONDS));
        assertEquals(1, ops.stats("q1").running());
        assertEquals(WorkerState.RUNNING, ops.list(new WorkerQuery("q1", WorkerKind.PERMANENT)).get(0).state());
        ops.stop(h, StopMode.ABORT);
        long deadline = System.nanoTime() + DurationSeconds(5);
        while (!ops.list(new WorkerQuery("q1", null)).isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        assertTrue(ops.list(new WorkerQuery("q1", null)).isEmpty());
        ops.close();
    }

    private static long DurationSeconds(int s) { return Duration.ofSeconds(s).toNanos(); }

    @Test
    void gracefulStopDoesNotInterruptInFlightWorkButAbortDoes() throws Exception {
        var ops = new LocalWorkerBackendOps();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        var interruptedDuringWork = new java.util.concurrent.atomic.AtomicBoolean(false);
        var h = ops.spawn(spec("k3"), () -> {
            started.countDown();
            try { finish.await(10, TimeUnit.SECONDS); } // in-flight "work"
            catch (InterruptedException e) { interruptedDuringWork.set(true); Thread.currentThread().interrupt(); }
        });
        assertTrue(started.await(5, TimeUnit.SECONDS));
        ops.stop(h, StopMode.GRACEFUL);
        finish.countDown(); // work completes on its own
        long deadline = System.nanoTime() + DurationSeconds(5);
        while (!ops.list(new WorkerQuery("q1", null)).isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(20);
        }
        assertTrue(ops.list(new WorkerQuery("q1", null)).isEmpty(), "graceful stop must let the worker exit");
        org.junit.jupiter.api.Assertions.assertFalse(interruptedDuringWork.get(),
                "GRACEFUL must not interrupt in-flight work (it strands deliveries mid-I/O)");

        CountDownLatch started2 = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        var h2 = ops.spawn(spec("k4"), () -> {
            started2.countDown();
            try { Thread.sleep(60_000); } catch (InterruptedException e) { interrupted.countDown(); }
        });
        assertTrue(started2.await(5, TimeUnit.SECONDS));
        ops.stop(h2, StopMode.ABORT);
        assertTrue(interrupted.await(5, TimeUnit.SECONDS), "ABORT must interrupt immediately");
        ops.close();
    }
}
