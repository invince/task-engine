package io.github.invince.taskengine.api;

import static org.junit.jupiter.api.Assertions.*;

import io.github.invince.taskengine.model.*;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ApiValuesTest {
    @Test void priorityOrderingLowToHigh() {
        assertTrue(Priority.LOW.compareTo(Priority.NORMAL) < 0);
        assertTrue(Priority.NORMAL.compareTo(Priority.HIGH) < 0);
        assertEquals(3, Priority.values().length);
    }

    @Test void taskOptionsDefaultsAndDefensiveCopy() {
        var o = TaskOptions.defaults();
        assertEquals(Priority.NORMAL, o.priority()); assertTrue(o.tags().isEmpty());
        assertNull(o.idempotencyKey()); assertNull(o.retryPolicy()); assertNull(o.deadline());
        var o2 = TaskOptions.builder().priority(null).tags(null).build();
        assertEquals(Priority.NORMAL, o2.priority()); assertTrue(o2.tags().isEmpty());
        assertThrows(UnsupportedOperationException.class, () -> o2.tags().put("k", "v"));
        var o3 = TaskOptions.builder().idempotencyKey("k").tags(Map.of("a", "b")).build();
        assertEquals("k", o3.idempotencyKey()); assertEquals(Map.of("a", "b"), o3.tags());
    }

    @Test void forkOptionsDefaultsAndValidation() {
        var o = ForkOptions.defaults("my");
        assertEquals("my", o.name()); assertEquals(ResultMode.AGGREGATE, o.resultMode());
        assertEquals(100_000, o.maxTasks()); assertTrue(o.tags().isEmpty()); assertNull(o.forkId()); assertNull(o.retention());
        var o2 = ForkOptions.builder().name("n").maxTasks(-5).resultMode(null).tags(null).build();
        assertEquals(100_000, o2.maxTasks()); assertEquals(ResultMode.AGGREGATE, o2.resultMode());
        assertThrows(NullPointerException.class, () -> ForkOptions.defaults(null));
        assertThrows(NullPointerException.class, () -> ForkOptions.builder().build());
        var o3 = ForkOptions.builder().name("n").maxTasks(7).forkId(ForkId.of("fid")).retention(Duration.ofHours(1)).includeLinkedResults(true).tags(Map.of("k","v")).build();
        assertEquals(7, o3.maxTasks()); assertEquals(ForkId.of("fid"), o3.forkId()); assertTrue(o3.includeLinkedResults());
    }

    @Test void joinOptionsDefaults() {
        var o = JoinOptions.defaults();
        assertEquals(JoinOptions.FailureMode.FAIL_FAST, o.failureMode()); assertTrue(o.autoSeal());
        assertFalse(o.cancelOnTimeout()); assertFalse(o.includeLinked());
        var o2 = new JoinOptions(null, false, true, true);
        assertEquals(JoinOptions.FailureMode.FAIL_FAST, o2.failureMode()); assertFalse(o2.autoSeal()); assertTrue(o2.cancelOnTimeout());
        assertEquals(JoinOptions.FailureMode.WAIT_ALL, new JoinOptions(JoinOptions.FailureMode.WAIT_ALL, true, false, false).failureMode());
    }

    private JoinResult<String> join(JoinState s, List<TaskFailure> f, long pending) {
        return new JoinResult<>(ForkId.of("f"), s, List.of(), f, List.of(), pending, Duration.ZERO);
    }

    @Test void joinResultSuccessAndRequire() {
        var ok = new JoinResult<String>(ForkId.of("f"), JoinState.COMPLETED,
                List.of(new TaskResult<>(TaskId.of("t"), "a.b", 1, 1, "v", Instant.now(), Instant.now())),
                List.of(), List.of(), 0, Duration.ofMillis(1));
        assertTrue(ok.succeeded()); assertSame(ok, ok.requireAllSucceeded());
        assertEquals(List.of("v"), ok.gather(List::copyOf));
        assertThrows(NullPointerException.class, () -> ok.gather(null));
        assertFalse(join(JoinState.COMPLETED, List.of(new TaskFailure(TaskId.of("t"), "a.b", 1, TaskState.FAILED, null, Instant.now())), 0).succeeded());
        assertFalse(join(JoinState.COMPLETED, List.of(), 2).succeeded());
        assertFalse(join(JoinState.TIMED_OUT, List.of(), 0).succeeded());
        assertThrows(TaskFailedException.class, () -> join(JoinState.TIMED_OUT, List.of(), 0).requireAllSucceeded());
        assertThrows(TaskFailedException.class, () -> join(JoinState.EXPIRED, List.of(), 0).requireAllSucceeded());
        assertThrows(TaskFailedException.class, () -> join(JoinState.COMPLETED, List.of(new TaskFailure(TaskId.of("t"), "a.b", 1, TaskState.FAILED, null, Instant.now())), 0).requireAllSucceeded());
        // CANCELLED with no failures/pending passes requireAllSucceeded per current impl (not TIMED_OUT/EXPIRED)
        var cancJoin = join(JoinState.CANCELLED, List.of(), 0);
        assertSame(cancJoin, cancJoin.requireAllSucceeded()); // note: CANCELLED not rejected today
        assertThrows(NullPointerException.class, () -> new JoinResult<>(null, JoinState.COMPLETED, null, null, null, 0, null));
        var n = new JoinResult<>(ForkId.of("f"), JoinState.COMPLETED, null, null, null, 0, null);
        assertTrue(n.results().isEmpty() && n.failures().isEmpty() && n.cancelled().isEmpty());
        assertThrows(UnsupportedOperationException.class, () -> n.results().add(null));
    }

    @Test void drainResult() {
        assertTrue(new DrainResult(0, 0, 0, 5).drained());
        assertFalse(new DrainResult(1, 0, 0, 0).drained());
        assertFalse(new DrainResult(0, 1, 0, 0).drained());
        assertFalse(new DrainResult(0, 0, 1, 0).drained());
    }

    @Test void taskRefValidationAndDelegation() {
        var r = new TaskRef(TaskId.of("t"), ForkId.of("f"), 3, "a.b");
        assertNull(r.route()); assertEquals(3, r.sequence());
        var r2 = new TaskRef(TaskId.of("t"), ForkId.of("f"), 3, "a.b", new RouteDecision("r", "q", Instant.now()));
        assertEquals("r", r2.route().ruleId());
        assertThrows(NullPointerException.class, () -> new TaskRef(null, ForkId.of("f"), 0, "a"));
        assertThrows(NullPointerException.class, () -> new TaskRef(TaskId.of("t"), null, 0, "a"));
    }

    @Test void taskTypeValidationAndCopies() {
        TaskType<String, String> t = TaskType.of("a.b", String.class, String.class, (in, ctx) -> in);
        assertNull(t.retryPolicy()); assertNull(t.defaultTimeout()); assertTrue(t.lifecycle().isEmpty());
        var p = RetryPolicy.fixed(2, Duration.ofMillis(5));
        assertEquals(p, t.withRetry(p).retryPolicy()); assertNull(t.withRetry(p).defaultTimeout());
        assertEquals(Duration.ofSeconds(2), t.withTimeout(Duration.ofSeconds(2)).defaultTimeout());
        assertThrows(NullPointerException.class, () -> t.withRetry(null));
        assertThrows(NullPointerException.class, () -> t.withTimeout(null));
        assertEquals(1, t.withLifecycle(new io.github.invince.taskengine.lifecycle.TaskLifecycle() {}).lifecycle().size());
        assertThrows(NullPointerException.class, () -> TaskType.<String,String>of(null, String.class, String.class, (i, c) -> i));
        assertThrows(NullPointerException.class, () -> TaskType.<String,String>of("a", null, String.class, (i, c) -> i));
        assertThrows(NullPointerException.class, () -> TaskType.<String,String>of("a", String.class, null, (i, c) -> i));
        assertThrows(NullPointerException.class, () -> TaskType.<String,String>of("a", String.class, String.class, null));
        var nt = new TaskType<>("a", String.class, String.class, (i, c) -> i, null, null, null);
        assertTrue(nt.lifecycle().isEmpty());
    }

    @Test void exceptionHierarchiesAndCauses() {
        assertTrue(new FatalTaskException("x") instanceof TaskException);
        assertTrue(new RetryableTaskException("x") instanceof TaskException);
        assertTrue(new TaskCancelledException("x") instanceof TaskException);
        assertTrue(new TaskTimeoutException("x") instanceof TaskException);
        assertTrue(new ForkClosedException("x") instanceof TaskException);
        assertTrue(new TaskFailedException("x") instanceof TaskException);
        var cause = new RuntimeException("c");
        assertSame(cause, new FatalTaskException("x", cause).getCause());
        assertSame(cause, new RetryableTaskException("x", cause).getCause());
        assertSame(cause, new TaskCancelledException("x", cause).getCause());
        assertEquals("x", new TaskTimeoutException("x").getMessage());
    }

    @Test void cancellationTokenIdempotentAndInterrupt() throws Exception {
        var tok = new CancellationToken();
        assertFalse(tok.isCancelled());
        tok.cancel(); assertTrue(tok.isCancelled());
        tok.cancel(); assertTrue(tok.isCancelled()); // idempotent no throw
        // bindOwner + cancel from same thread: current thread gets interrupted; clear flag
        var tok2 = new CancellationToken();
        tok2.bindOwner(Thread.currentThread());
        tok2.cancel();
        assertTrue(Thread.currentThread().isInterrupted());
        assertTrue(Thread.interrupted()); // clears
        tok2.clearOwner();
        tok2.bindOwner(Thread.currentThread()); tok2.clearOwner(); // clear only if current matches
    }

    @Test void taskContextRemainingDefaults() {
        // Minimal TaskContext impl relying on default remaining()
        java.util.concurrent.atomic.AtomicReference<java.util.Optional<java.time.Instant>> dl =
            new java.util.concurrent.atomic.AtomicReference<>(java.util.Optional.empty());
        var ctx = new TaskContext() {
            public TaskId taskId() { return TaskId.of("t"); }
            public ForkId forkId() { return ForkId.of("f"); }
            public String typeId() { return "a.b"; }
            public int attempt() { return 1; }
            public Instant submittedAt() { return Instant.now(); }
            public Instant startedAt() { return Instant.now(); }
            public java.util.Optional<Instant> deadline() { return dl.get(); }
            public CancellationToken cancellation() { return new CancellationToken(); }
            public void heartbeat() {}
            public <R> Fork<R> forkDetached(ForkOptions o) { throw new UnsupportedOperationException(); }
            public Map<String, String> tags() { return Map.of(); }
        };
        assertEquals(Duration.ofSeconds(5), ctx.remaining(Duration.ofSeconds(5)));
        dl.set(java.util.Optional.of(Instant.now().plusSeconds(60)));
        var left = ctx.remaining(Duration.ofSeconds(5));
        assertTrue(left.compareTo(Duration.ofSeconds(50)) > 0 && left.compareTo(Duration.ofSeconds(60)) <= 0, left.toString());
        dl.set(java.util.Optional.of(Instant.now().minusSeconds(10)));
        assertEquals(Duration.ZERO, ctx.remaining(Duration.ofSeconds(5)));
        assertThrows(UnsupportedOperationException.class, () -> ctx.outbox());
    }
}
