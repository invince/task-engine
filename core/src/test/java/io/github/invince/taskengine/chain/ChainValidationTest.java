package io.github.invince.taskengine.chain;

import static org.junit.jupiter.api.Assertions.*;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.*;
import io.github.invince.taskengine.model.*;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;

class ChainValidationTest {
    static class FakeEngine implements TaskEngine {
        final EngineConfig cfg; final Optional<TaskType<?,?>> sole;
        FakeEngine(String q) { this(q, Optional.empty()); }
        FakeEngine(String q, Optional<TaskType<?,?>> sole) { cfg = EngineConfig.builder().queue(q).build(); this.sole = sole; }
        public <R> Fork<R> fork(ForkOptions o) { throw new UnsupportedOperationException(); }
        public <I,O> TaskRef dispatch(TaskType<I,O> t, I in) { throw new UnsupportedOperationException(); }
        public <I,O> O call(TaskType<I,O> t, I in, Duration d) { throw new UnsupportedOperationException(); }
        public Optional<TaskType<?,?>> soleType() { return sole; }
        public String name() { return cfg.queue(); }
        public EngineConfig config() { return cfg; }
        public void start(){} public void pause(){} public void resume(){} public boolean isPaused(){return false;}
        public void retire(){} public DrainResult drain(Duration d){return new DrainResult(0,0,0,0);}
        public boolean awaitQuiescence(Duration d){return true;}
        public void requestWorker(WorkerKind k){}
        public EngineStatus status(){return new EngineStatus(name(), cfg.queue(), null,0,false,false);}
        public void stop(){} public void close(){}
    }

    static class CollectingContext implements TaskContext {
        final List<Object> enqueued = new ArrayList<>();
        final List<String> types = new ArrayList<>();
        public TaskId taskId(){return TaskId.of("t");}
        public ForkId forkId(){return ForkId.of("f");}
        public String typeId(){return "src.type";}
        public int attempt(){return 1;}
        public Instant submittedAt(){return Instant.now();}
        public Instant startedAt(){return Instant.now();}
        public Optional<Instant> deadline(){return Optional.empty();}
        public CancellationToken cancellation(){return new CancellationToken();}
        public void heartbeat(){}
        public <R> Fork<R> forkDetached(ForkOptions o){throw new UnsupportedOperationException();}
        public Map<String,String> tags(){return new HashMap<>();}
        @Override public Outbox outbox(){ return new Outbox(){
            @SuppressWarnings("unchecked") public <I,O> void enqueue(TaskType<I,O> type, I input){ types.add(type.id()); enqueued.add(input); }
        };}
    }

    private TaskType<String,String> type(String id){ return TaskType.of(id, String.class, String.class, (in,c)->in); }

    @Test void hasPendingChainEntriesSeesBeyondFirstWindow() {
        // Regression: pollOutboxEntries(limit) returns only a prefix; a fixed
        // 64-entry window missed this chain's continuation at index 199, so
        // join could report completion while downstream work was pending.
        var entries = new ArrayList<OutboxEntry>();
        for (int i = 0; i < 200; i++) {
            entries.add(new OutboxEntry("e" + i, TaskId.of("t" + i), ForkId.of("f"), "x.y", "p",
                    Instant.now(), i == 199 ? "target-chain" : "other-chain"));
        }
        var eng = new FakeEngine("q") {
            @Override public List<OutboxEntry> pollOutboxEntries(int limit) {
                return entries.subList(0, Math.min(limit, entries.size()));
            }
        };
        assertTrue(ChainedEngine.hasPendingChainEntries(List.of(eng), "target-chain"));
        assertFalse(ChainedEngine.hasPendingChainEntries(List.of(eng), "absent-chain"));
        assertEquals(200, ChainedEngine.pollAllOutbox(eng).size());
    }

    @Test void nextEdgeExactlyOneMapper() {
        var eng = new FakeEngine("q"); var t = type("a.b");
        var m = NextEdge.main(eng, t, x -> x);
        assertNotNull(m.mapper()); assertNull(m.failureMapper());
        var n = NextEdge.notify(eng, t, x -> x);
        assertNotNull(n.mapper());
        var f = NextEdge.onFailure(eng, t, e -> "comp");
        assertNull(f.mapper()); assertNotNull(f.failureMapper());
        assertThrows(IllegalArgumentException.class, () -> new NextEdge(eng, t, x->x, e->e));
        assertThrows(IllegalArgumentException.class, () -> new NextEdge(eng, t, null, null));
        assertThrows(NullPointerException.class, () -> new NextEdge(null, t, x->x, null));
        assertThrows(NullPointerException.class, () -> new NextEdge(eng, null, x->x, null));
        assertThrows(IllegalArgumentException.class, () -> NextEdge.onFailure(eng, t, null)); // both null -> IAE from record validation
    }

    @Test void stageDefaultsAndDefensiveCopy() {
        var eng = new FakeEngine("q"); var t = type("a.b");
        var s = new Stage<>(eng, t, null);
        assertTrue(s.next().isEmpty());
        assertThrows(NullPointerException.class, () -> new Stage<>(null, t, List.of()));
        assertThrows(NullPointerException.class, () -> new Stage<>(eng, null, List.of()));
        var edge = NextEdge.main(eng, t, x->x);
        var s2 = new Stage<>(eng, t, new ArrayList<>(List.of(edge)));
        assertEquals(1, s2.next().size());
        assertThrows(UnsupportedOperationException.class, () -> s2.next().add(edge));
    }

    @Test void stageDecorateAddsHookPerEdgePreservingType() {
        var eng = new FakeEngine("q"); var t = type("a.b");
        var e1 = NextEdge.main(eng, type("next.a"), x -> x);
        var e2 = NextEdge.onFailure(eng, type("next.b"), err -> "x");
        var d = Stage.decorate(t, List.of(e1, e2));
        assertEquals("a.b", d.type().id()); assertEquals(2, d.edges().size()); assertEquals(2, d.type().lifecycle().size());
        var single = Stage.decorate(t, e1);
        assertEquals(1, single.type().lifecycle().size());
        assertThrows(NullPointerException.class, () -> Stage.decorate(null, List.of()));
        assertThrows(NullPointerException.class, () -> Stage.decorate(t, (List<NextEdge>) null));
        assertThrows(NullPointerException.class, () -> Stage.decorate(t, (NextEdge) null));
        var stage = d.toStage(eng);
        assertSame(d.type(), stage.type()); assertEquals(d.edges(), stage.next());
        assertThrows(NullPointerException.class, () -> d.toStage(null));
        assertThrows(NullPointerException.class, () -> new Stage.Decorated<>(null, List.of()));
        assertThrows(NullPointerException.class, () -> new Stage.Decorated<>(t, null));
    }

    @Test void decorateHooksExpandIterableSkipNullsAndIgnoreNullResult() {
        var eng = new FakeEngine("q");
        var next = type("next.type");
        // Success hook: Iterable expands, null elements skipped
        var d = Stage.decorate(type("a.b"), NextEdge.main(eng, next, x -> Arrays.asList("one", null, "two")));
        var ctx = new CollectingContext();
        d.type().lifecycle().get(0).onOutboxSuccess(ctx, "ignored-input");
        assertEquals(List.of("one", "two"), ctx.enqueued); assertEquals(List.of("next.type","next.type"), ctx.types);
        // Single value
        var d2 = Stage.decorate(type("a.b"), NextEdge.main(eng, next, x -> "single"));
        var ctx2 = new CollectingContext();
        d2.type().lifecycle().get(0).onOutboxSuccess(ctx2, "in");
        assertEquals(List.of("single"), ctx2.enqueued);
        // Null result -> nothing
        var d3 = Stage.decorate(type("a.b"), NextEdge.main(eng, next, x -> null));
        var ctx3 = new CollectingContext();
        d3.type().lifecycle().get(0).onOutboxSuccess(ctx3, "in");
        assertTrue(ctx3.enqueued.isEmpty());
        // Empty iterable -> nothing
        var d4 = Stage.decorate(type("a.b"), NextEdge.main(eng, next, x -> List.of()));
        var ctx4 = new CollectingContext();
        d4.type().lifecycle().get(0).onOutboxSuccess(ctx4, "in");
        assertTrue(ctx4.enqueued.isEmpty());
        // Success hook must NOT fire on failure entry point
        var ctx5 = new CollectingContext();
        d.type().lifecycle().get(0).onOutboxFailure(ctx5, new RuntimeException("x"));
        assertTrue(ctx5.enqueued.isEmpty());
    }

    @Test void failureHookUsesFailureMapperAndThrowable() {
        var eng = new FakeEngine("q"); var next = type("comp.type");
        AtomicCapture cap = new AtomicCapture();
        var d = Stage.decorate(type("a.b"), NextEdge.onFailure(eng, next, err -> { cap.value = err; return "compensate"; }));
        var ctx = new CollectingContext();
        var boom = new RuntimeException("boom");
        d.type().lifecycle().get(0).onOutboxFailure(ctx, boom);
        assertSame(boom, cap.value); assertEquals(List.of("compensate"), ctx.enqueued);
        // Failure hook does not fire on success
        var ctx2 = new CollectingContext();
        d.type().lifecycle().get(0).onOutboxSuccess(ctx2, "ok");
        assertTrue(ctx2.enqueued.isEmpty());
    }
    static class AtomicCapture { Throwable value; }

    @Test void layerEntryConfigFormValidation() {
        var cfg = EngineConfig.builder().queue("q").build(); var t = type("a.b");
        var e = new LayerEntry<>(cfg, t, null);
        assertEquals(cfg, e.config()); assertEquals(t, e.type()); assertNull(e.engine());
        assertThrows(NullPointerException.class, () -> new LayerEntry<>(null, t, null));
        assertThrows(NullPointerException.class, () -> new LayerEntry<>(cfg, null, null));
    }

    @Test void layerEntryPrebuiltDerivesTypeAndConfig() {
        var t = type("a.b");
        var eng = new FakeEngine("pq", Optional.of(t));
        var e = LayerEntry.<String>prebuilt(eng, x -> x);
        assertSame(t, e.type()); assertEquals(eng.config(), e.config()); assertSame(eng, e.engine());
        assertThrows(NullPointerException.class, () -> LayerEntry.prebuilt(null, x -> x));
        var empty = new FakeEngine("eq");
        assertThrows(IllegalArgumentException.class, () -> LayerEntry.prebuilt(empty, x -> x));
        // Canonical constructor with mismatched prebuilt type rejected
        assertThrows(IllegalArgumentException.class, () -> new LayerEntry<>(null, type("other.type"), x->x, eng));
    }
}
