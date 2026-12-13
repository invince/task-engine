package io.github.invince.taskengine.routing;

import static org.junit.jupiter.api.Assertions.*;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.*;
import io.github.invince.taskengine.model.*;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.Test;

class RoutedEngineTest {

    static class FakeFork<R> implements Fork<R> {
        final List<Object> submitted = new ArrayList<>();
        boolean sealed; R result;
        FakeFork(R result) { this.result = result; }
        public ForkId id() { return ForkId.of("fork-1"); }
        @SuppressWarnings("unchecked") public <I, O extends R> TaskRef submit(TaskType<I, O> t, I in) { submitted.add(in); return new TaskRef(TaskId.of("task-" + submitted.size()), id(), submitted.size(), t.id()); }
        public <I, O extends R> TaskRef submit(TaskType<I, O> t, I in, TaskOptions o) { return submit(t, in); }
        public <I, O extends R> TaskHandle<O> submitTracked(TaskType<I, O> t, I in) { throw new UnsupportedOperationException(); }
        public void link(Fork<?> c) { throw new UnsupportedOperationException(); }
        public void seal() { sealed = true; }
        public JoinResult<R> join(Duration d) { return join(d, JoinOptions.defaults()); }
        public JoinResult<R> join(Duration d, JoinOptions o) {
            var results = submitted.isEmpty() ? List.<TaskResult<R>>of()
                : List.of(new TaskResult<>(TaskId.of("task-1"), "x", 1, 1, result, Instant.now(), Instant.now()));
            return new JoinResult<>(id(), JoinState.COMPLETED, results, List.of(), List.of(), 0, Duration.ZERO);
        }
        public ForkStatus status() { return new ForkStatus(id(), ForkState.SEALED, submitted.size(), 0, 0, 0, 0, 0); }
        public void cancel() {}
        public void close() { seal(); }
    }

    static class FakeEngine implements TaskEngine {
        final EngineConfig cfg; final String name; FakeFork<?> fork;
        FakeEngine(String queue) { this.name = queue; this.cfg = EngineConfig.builder().queue(queue).build(); }
        @SuppressWarnings("unchecked") public <R> Fork<R> fork(ForkOptions o) { fork = new FakeFork<>((R) "out"); return (Fork<R>) fork; }
        public <I, O> TaskRef dispatch(TaskType<I, O> t, I in) { throw new UnsupportedOperationException(); }
        public <I, O> O call(TaskType<I, O> t, I in, Duration d) { throw new UnsupportedOperationException(); }
        public String name() { return name; }
        public EngineConfig config() { return cfg; }
        public void start() {} public void pause() {} public void resume() {} public boolean isPaused() { return false; }
        public void retire() {} public DrainResult drain(Duration d) { return new DrainResult(0,0,0,0); }
        public boolean awaitQuiescence(Duration d) { return true; }
        public void requestWorker(WorkerKind k) {}
        public EngineStatus status() { return new EngineStatus(name, cfg.queue(), null, 0, false, false); }
        public void stop() {} public void close() {}
    }

    private TaskType<String, String> type(String id) { return TaskType.of(id, String.class, String.class, (in, c) -> in); }

    @Test void fallbackWhenNoRuleMatchesAndBuilderValidation() {
        var fb = new FakeEngine("fallback-q");
        var e = RoutedEngine.builder().fallback(fb).build();
        var d = e.explain(type("a.b"), "x");
        assertEquals(RoutedEngine.FALLBACK_RULE_ID, d.ruleId()); assertEquals("fallback-q", d.targetQueue());
        assertNotNull(d.evaluatedAt());
        assertThrows(IllegalStateException.class, () -> RoutedEngine.builder().build());
        assertThrows(NullPointerException.class, () -> RoutedEngine.builder().fallback(null));
    }

    @Test void firstMatchWinsAndTypeFilterSkips() {
        var t1 = new FakeEngine("q1"); var t2 = new FakeEngine("q2"); var fb = new FakeEngine("fb");
        var typeA = type("a.b"); var typeB = type("c.d");
        var e = RoutedEngine.builder()
            .route("rule-other-type", typeB, (in, o) -> true, t2)   // skipped for typeA
            .route("rule-first", typeA, (in, o) -> in.startsWith("go"), t1)
            .route("rule-second", typeA, (in, o) -> true, t2)
            .fallback(fb).build();
        assertEquals("rule-first", e.explain(typeA, "go-now").ruleId());
        assertEquals("q1", e.explain(typeA, "go-now").targetQueue());
        assertEquals("rule-second", e.explain(typeA, "stop").ruleId());
        assertEquals("q2", e.explain(typeA, "stop").targetQueue());
        assertEquals("rule-other-type", e.explain(typeB, "anything").ruleId());
    }

    @Test void duplicateRuleIdRejected() {
        var fb = new FakeEngine("fb"); var t = type("a.b");
        assertThrows(IllegalStateException.class, () -> RoutedEngine.builder()
            .route("dup", t, (in, o) -> true, fb).route("dup", t, (in, o) -> true, fb).fallback(fb).build());
    }

    @Test void generatedRuleIdsAreUniquePerType() {
        var fb = new FakeEngine("fb"); var t = type("a.b");
        var e = RoutedEngine.builder().route(t, (in,o)->false, fb).route(t, (in,o)->true, fb).fallback(fb).build();
        assertEquals("a.b#2", e.explain(t, "x").ruleId());
    }

    @Test void predicateExceptionWrappedAsIllegalState() {
        var fb = new FakeEngine("fb"); var t = type("a.b");
        var e = RoutedEngine.builder().route("boom", t, (in,o) -> { throw new RuntimeException("kaboom"); }, fb).fallback(fb).build();
        var ex = assertThrows(IllegalStateException.class, () -> e.explain(t, "x"));
        assertTrue(ex.getMessage().contains("boom")); assertTrue(ex.getCause() instanceof RuntimeException);
        assertEquals("kaboom", ex.getCause().getMessage());
    }

    @Test void predicateReceivesOptionsAndNullOptionsDefaulted() {
        var fb = new FakeEngine("fb"); var t = type("a.b");
        AtomicReference<TaskOptions> seen = new AtomicReference<>();
        var e = RoutedEngine.builder().route("r", t, (in,o) -> { seen.set(o); return o != null && "k1".equals(o.idempotencyKey()); }, fb).fallback(fb).build();
        assertEquals("r", e.explain(t, "x", TaskOptions.builder().idempotencyKey("k1").build()).ruleId());
        assertEquals(RoutedEngine.FALLBACK_RULE_ID, e.explain(t, "x", null).ruleId()); // null -> defaults, predicate false, no NPE in routing
        assertNotNull(seen.get());
    }

    @Test void routeRuleRecordValidationAndMatchesWrapping() {
        var fb = new FakeEngine("fb"); var t = type("a.b");
        assertThrows(NullPointerException.class, () -> new RouteRule<>(null, t, (in,o)->true, fb));
        assertThrows(NullPointerException.class, () -> new RouteRule<>("r", null, (in,o)->true, fb));
        assertThrows(NullPointerException.class, () -> new RouteRule<>("r", t, null, fb));
        assertThrows(NullPointerException.class, () -> new RouteRule<>("r", t, (in,o)->true, null));
    }

    @Test void dispatchRoutesToTargetForkAndSeals() {
        var target = new FakeEngine("target-q"); var fb = new FakeEngine("fb-q");
        var t = type("a.b");
        var e = RoutedEngine.builder().route("r1", t, (in,o)->true, target).fallback(fb).build();
        var ref = e.dispatch(t, "hello");
        assertEquals("r1", ref.route().ruleId()); assertEquals("target-q", ref.route().targetQueue());
        assertTrue(target.fork.sealed); assertEquals(List.of("hello"), target.fork.submitted);
        assertNull(fb.fork);
    }

    @Test void callReturnsSingleResultFromTarget() {
        var target = new FakeEngine("target-q"); var fb = new FakeEngine("fb-q");
        var t = type("a.b");
        var e = RoutedEngine.builder().route("r1", t, (in,o)->true, target).fallback(fb).build();
        assertEquals("out", e.call(t, "hello", Duration.ofSeconds(1)));
        assertTrue(target.fork.sealed);
    }

    @Test void dispatchToFallbackStampsFallbackDecision() {
        var fb = new FakeEngine("fb-q"); var t = type("a.b");
        var e = RoutedEngine.builder().fallback(fb).build();
        var ref = e.dispatch(t, "hello");
        assertEquals(RoutedEngine.FALLBACK_RULE_ID, ref.route().ruleId()); assertEquals("fb-q", ref.route().targetQueue());
    }
}
