package io.github.invince.taskengine.spi;

import static org.junit.jupiter.api.Assertions.*;

import io.github.invince.taskengine.api.Priority;
import io.github.invince.taskengine.model.*;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;

class SpiHelpersTest {
    private Envelope env() {
        return new Envelope(TaskId.of("t"), ForkId.of("f"), "a.b", 0, 1, null, null, null, null, null, null, null, null, null);
    }
    private Delivery delivery() { return new Delivery(env(), "d1", 1, "w1"); }

    @Test void completionFactories() {
        var d = delivery();
        assertTrue(Completion.applied(d).applied()); assertEquals(Completion.Outcome.APPLIED, Completion.applied(d).outcome());
        assertFalse(Completion.stale(d).applied()); assertEquals(Completion.Outcome.STALE, Completion.stale(d).outcome());
        assertEquals(Completion.Outcome.CANCELLED, Completion.cancelled(d).outcome());
        assertSame(d, Completion.applied(d).delivery());
        assertThrows(NullPointerException.class, () -> new Completion(null, Completion.Outcome.APPLIED));
        assertThrows(NullPointerException.class, () -> Completion.applied(null));
    }

    @Test void workerCapabilities() {
        var all = WorkerBackendCapabilities.all();
        assertTrue(all.canSpawn(WorkerKind.PERMANENT) && all.canSpawn(WorkerKind.ONESHOT));
        assertTrue(all.canStop(WorkerKind.PERMANENT) && all.canStop(WorkerKind.ONESHOT));
        var none = WorkerBackendCapabilities.none();
        assertFalse(none.canSpawn(WorkerKind.PERMANENT) || none.canSpawn(WorkerKind.ONESHOT) || none.canStop(WorkerKind.PERMANENT) || none.canStop(WorkerKind.ONESHOT));
        var mixed = new WorkerBackendCapabilities(true, false, false, true);
        assertTrue(mixed.canSpawn(WorkerKind.PERMANENT)); assertFalse(mixed.canSpawn(WorkerKind.ONESHOT));
        assertFalse(mixed.canStop(WorkerKind.PERMANENT)); assertTrue(mixed.canStop(WorkerKind.ONESHOT));
    }

    @Test void transitionPlanDefaults() {
        var p = new TransitionPlan(ForkId.of("f"), 3, null, false, 0, null);
        assertEquals(VersionGuard.REQUIRED, p.guard()); assertTrue(p.mutations().isEmpty());
        assertThrows(NullPointerException.class, () -> new TransitionPlan(null, 0, null, false, 0, null));
        var p2 = new TransitionPlan(ForkId.of("f"), 0, VersionGuard.SKIP, true, 5, java.util.List.of());
        assertEquals(VersionGuard.SKIP, p2.guard()); assertTrue(p2.criticalWrite()); assertEquals(5, p2.sequence());
    }

    @Test void noOpWorkerOps() {
        var ops = new NoOpWorkerBackendOps();
        assertThrows(UnsupportedOperationException.class, () -> ops.spawn(new WorkerSpec("q", WorkerKind.PERMANENT, 1, "k", null, null), () -> {}));
        assertThrows(UnsupportedOperationException.class, () -> ops.stop(new WorkerHandle("h", WorkerKind.PERMANENT, "q"), StopMode.GRACEFUL));
        assertTrue(ops.list(new WorkerQuery("q", null)).isEmpty());
        assertTrue(ops.list(new WorkerQuery("q", WorkerKind.ONESHOT)).isEmpty());
        var st = ops.stats("myq");
        assertEquals("myq", st.queue()); assertEquals(0, st.desired()); assertEquals(0, st.actual()); assertEquals(0, st.starting()); assertEquals(0, st.running());
        assertEquals(WorkerBackendCapabilities.none(), ops.capabilities());
        assertDoesNotThrow(ops::close);
    }

    @Test void workerValueTypesDefensiveMaps() {
        var spec = new WorkerSpec("q", WorkerKind.PERMANENT, 2, "k", null, null);
        assertTrue(spec.labels().isEmpty() && spec.config().isEmpty());
        assertThrows(UnsupportedOperationException.class, () -> spec.labels().put("a", "b"));
        var info = new WorkerInfo("w1", WorkerKind.ONESHOT, "q", WorkerState.RUNNING, Instant.now(), null);
        assertTrue(info.attributes().isEmpty());
        var h = new WorkerHandle("h1", WorkerKind.PERMANENT, "q");
        assertEquals("h1", h.id());
    }

    @Test void subscriptionNoopCloseIsIdempotent() {
        assertDoesNotThrow(() -> Subscription.NOOP.close());
        assertDoesNotThrow(() -> { Subscription.NOOP.close(); Subscription.NOOP.close(); });
    }

    @Test void conflictExceptionMessage() {
        var e = new ConflictException("ver mismatch");
        assertTrue(e instanceof RuntimeException); assertEquals("ver mismatch", e.getMessage());
    }
}
