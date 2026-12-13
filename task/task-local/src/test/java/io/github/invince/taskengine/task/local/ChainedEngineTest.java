package io.github.invince.taskengine.task.local;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.EngineManager;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.chain.ChainedEngine;
import io.github.invince.taskengine.chain.LayerEntry;
import io.github.invince.taskengine.chain.NextEdge;
import io.github.invince.taskengine.chain.Stage;
import io.github.invince.taskengine.model.SpawnMode;
import java.time.Duration;
import java.util.List;
import io.github.invince.taskengine.model.ForkState;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CountDownLatch;
import java.util.Set;
import java.util.HashSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Three-stage chain across three single-type engines:
 * order --outbox--> notify --outbox--> audit. Continuation payloads are
 * transformed by each link's mapper; delivery rides the source engine relay.
 */
class ChainedEngineTest {
    static final String ORDER_Q = "chain-order";
    static final String NOTIFY_Q = "chain-notify";
    static final String AUDIT_Q = "chain-audit";

    private EngineManager manager;
    /** Chains built via the integrated stage(...) path own their engines; closed here. */
    private ChainedEngine ownedChain;
    private final List<String> auditReceived = new CopyOnWriteArrayList<>();

    @AfterEach void tearDown() {
        if (manager != null) manager.close();
        if (ownedChain != null) ownedChain.close();
    }

    private EngineConfig config(String queue) {
        return EngineConfig.builder()
                .queue(queue)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(2)
                .outboxPollInterval(Duration.ofMillis(20))
                .claimTimeout(Duration.ofMillis(100))
                .joinPollInterval(Duration.ofMillis(10))
                .build();
    }

    private TaskType<String, String> auditType = TaskType.of("chain.audit", String.class, String.class,
            (in, ctx) -> { auditReceived.add(in); return "audited"; });

    private void awaitTrue(String what, BooleanSupplier cond) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline) {
            if (cond.getAsBoolean()) return;
            Thread.sleep(10);
        }
        throw new AssertionError("condition not met within 5s: " + what);
    }

    @Test
    void threeStageChainContinuesAcrossEnginesViaOutbox() throws Exception {
        var notifyPlain = TaskType.of("chain.notify", String.class, String.class,
                (in, ctx) -> "noted:" + in);
        var orderPlain = TaskType.of("chain.order", String.class, String.class,
                (in, ctx) -> "processed:" + in);

        var chain = ChainedEngine.builder()
                .engineFactory(LocalTaskEngines::local)
                .stage(config(ORDER_Q), orderPlain)
                .stage(config(NOTIFY_Q), notifyPlain, r -> "stage2:" + r)
                .stage(config(AUDIT_Q), auditType, r -> r)
                .build();
        ownedChain = chain;
        chain.start();

        var ref = chain.dispatch(orderPlain, "A1");
        assertEquals("chain.order", ref.typeId());

        awaitTrue("audit stage received chain output",
                () -> auditReceived.equals(List.of("noted:stage2:processed:A1")));
        assertEquals(List.of("noted:stage2:processed:A1"), auditReceived);
    }

    @Test
    void duplicateStageRejectedAndUnknownTypeFails() {
        var t = TaskType.of("chain.x", String.class, String.class, (in, ctx) -> in);
        var e = LocalTaskEngines.local(config(ORDER_Q), HandlerRegistry.of(t));
        try {
            var builder = ChainedEngine.builder().stage(new Stage<>(e, t, List.of()));
            assertThrows(IllegalStateException.class,
                    () -> builder.stage(new Stage<>(e, t, List.of())));
            var chain = builder.build();
            var other = TaskType.of("chain.other", String.class, String.class, (in, ctx) -> in);
            assertThrows(IllegalArgumentException.class, () -> chain.dispatch(other, "x"));
        } finally {
            e.close();
        }
    }

    @Test
    void fanOutMainChainPlusNotifySideEdgeAndDeliverSmsEdge() throws Exception {
        List<String> notifyReceived = new CopyOnWriteArrayList<>();
        List<String> smsReceived = new CopyOnWriteArrayList<>();

        var notify = TaskType.of("fan.notify", String.class, String.class,
                (in, ctx) -> { notifyReceived.add(in); return "noted"; });
        var sms = TaskType.of("fan.sms", String.class, String.class,
                (in, ctx) -> { smsReceived.add(in); return "sent"; });
        var deliverPlain = TaskType.of("fan.deliver", String.class, String.class,
                (in, ctx) -> "delivered:" + in);
        var orderPlain = TaskType.of("fan.order", String.class, String.class,
                (in, ctx) -> "processed:" + in);

        // Selective fan-out (deliver-only -> sms) is not a plain layer graph,
        // so this stays on the pre-built Stage path: decorate leaf-first.
        var notifyEngine = LocalTaskEngines.local(config("fan-notify"), HandlerRegistry.of(notify));
        var smsEngine = LocalTaskEngines.local(config("fan-sms"), HandlerRegistry.of(sms));
        var deliverStaged = Stage.decorate(deliverPlain,
                NextEdge.main(smsEngine, sms, r -> "sms:" + r));
        var deliverEngine = LocalTaskEngines.local(config("fan-deliver"),
                HandlerRegistry.of(deliverStaged.type()));
        // main chain edge + side-effect edge on the same terminal stage
        var orderStaged = Stage.decorate(orderPlain, List.of(
                NextEdge.main(deliverEngine, deliverPlain, r -> "deliver-for:" + r),
                NextEdge.notify(notifyEngine, notify, r -> "notify:" + r)));
        var orderEngine = LocalTaskEngines.local(config("fan-order"),
                HandlerRegistry.of(orderStaged.type()));

        manager = EngineManager.builder()
                .engine("fan-order", orderEngine)
                .engine("fan-deliver", deliverEngine)
                .engine("fan-notify", notifyEngine)
                .engine("fan-sms", smsEngine)
                .build();
        manager.startAll();

        var chain = ChainedEngine.builder()
                .stage(orderStaged.toStage(orderEngine))
                .stage(deliverStaged.toStage(deliverEngine))
                .stage(new Stage<>(notifyEngine, notify, List.of()))
                .stage(new Stage<>(smsEngine, sms, List.of()))
                .build();

        chain.dispatch(orderPlain, "A1");

        awaitTrue("notify side edge delivered",
                () -> notifyReceived.equals(List.of("notify:processed:A1")));
        awaitTrue("deliver main chain then sms edge delivered",
                () -> smsReceived.equals(List.of("sms:delivered:deliver-for:processed:A1")));
    }

    @Test
    void failureContinuationDeliversOnDeadLetter() throws Exception {
        List<String> compensations = new CopyOnWriteArrayList<>();
        var compensate = TaskType.of("fan.compensate", String.class, String.class,
                (in, ctx) -> { compensations.add(in); return "compensated"; });
        var orderPlain = TaskType.of("fan.order", String.class, String.class,
                (in, ctx) -> { throw new io.github.invince.taskengine.api.FatalTaskException("boom"); });

        var compEngine = LocalTaskEngines.local(config("fan-comp"), HandlerRegistry.of(compensate));
        var orderStaged = Stage.decorate(orderPlain,
                NextEdge.onFailure(compEngine, compensate, err -> "failed:" + err.getMessage()));
        var orderEngine = LocalTaskEngines.local(config("fan-order"),
                HandlerRegistry.of(orderStaged.type()));
        manager = EngineManager.builder()
                .engine("fan-order", orderEngine)
                .engine("fan-comp", compEngine)
                .build();
        manager.startAll();

        var chain = ChainedEngine.builder()
                .stage(orderStaged.toStage(orderEngine))
                .stage(new Stage<>(compEngine, compensate, List.of()))
                .build();

        chain.dispatch(orderPlain, "A1");
        awaitTrue("failure continuation delivered",
                () -> compensations.equals(List.of("failed:boom")));
    }

    // docs/12 §14: mapper throws -> chain converges per failure policy; next stage
    // never runs; the failing stage's task is dead-lettered with its output payload.
    // Currently failing: ChainTypes.continuationHook runs the mapper in
    // onOutboxSuccess, whose exceptions LifecycleChain swallows (warn only), so the
    // stage task succeeds, no continuation/DLQ/failure-edge happens and the chain
    // silently stalls. Enable once mapper failures fail the stage task.
    @org.junit.jupiter.api.Disabled("mapper exception swallowed by LifecycleChain; chain stalls instead of converging (docs/12 §14)")
    @Test
    void mapperThrowsConvergesViaFailureEdgeAndDeadLetters() throws Exception {
        List<String> stage2Received = new CopyOnWriteArrayList<>();
        List<String> compensations = new CopyOnWriteArrayList<>();
        var stage2 = TaskType.of("fan.stage2", String.class, String.class,
                (in, ctx) -> { stage2Received.add(in); return "stage2"; });
        var compensate = TaskType.of("fan.compensate", String.class, String.class,
                (in, ctx) -> { compensations.add(in); return "compensated"; });
        var orderPlain = TaskType.of("fan.order", String.class, String.class,
                (in, ctx) -> "processed:" + in);

        var stage2Engine = LocalTaskEngines.local(config("fan-stage2"), HandlerRegistry.of(stage2));
        var compEngine = LocalTaskEngines.local(config("fan-comp"), HandlerRegistry.of(compensate));
        java.util.function.Function<Object, String> badMapper = r -> {
            throw new IllegalStateException("mapper boom");
        };
        var orderStaged = Stage.decorate(orderPlain, List.of(
                NextEdge.main(stage2Engine, stage2, badMapper),
                NextEdge.onFailure(compEngine, compensate, err -> "failed:" + err.getMessage())));
        var orderEngine = LocalTaskEngines.local(config("fan-order"),
                HandlerRegistry.of(orderStaged.type()));
        manager = EngineManager.builder()
                .engine("fan-order", orderEngine)
                .engine("fan-stage2", stage2Engine)
                .engine("fan-comp", compEngine)
                .build();
        manager.startAll();

        var chain = ChainedEngine.builder()
                .stage(orderStaged.toStage(orderEngine))
                .stage(new Stage<>(stage2Engine, stage2, List.of()))
                .stage(new Stage<>(compEngine, compensate, List.of()))
                .build();

        chain.dispatch(orderPlain, "A1");
        // Default retry policy retries the stage task first (mapper throws on every
        // attempt); the failure edge fires only once attempts are exhausted.
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline && compensations.isEmpty()) Thread.sleep(50);
        assertEquals(List.of("failed:mapper boom"), compensations,
                "failure edge must compensate the mapper failure");
        assertEquals(List.of(), stage2Received, "next stage must not run when its mapper throws");
        long dlqDeadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < dlqDeadline
                && orderEngine.listDeadLetters(10).stream()
                        .noneMatch(d -> "A1".equals(d.envelope().payload()))) {
            Thread.sleep(50);
        }
        assertTrue(orderEngine.listDeadLetters(10).stream()
                .anyMatch(d -> "A1".equals(d.envelope().payload())),
                "failing stage task must be dead-lettered with its payload");
    }

    @Test
    void expandsOneResultToManyNextTasks() throws Exception {
        List<String> items = new CopyOnWriteArrayList<>();
        var item = TaskType.of("fan.item", String.class, String.class,
                (in, ctx) -> { items.add(in); return "item-done"; });
        var orderPlain = TaskType.of("fan.order", String.class, String.class,
                (in, ctx) -> in);

        var chain = ChainedEngine.builder()
                .engineFactory(LocalTaskEngines::local)
                .stage(config("fan-order"), orderPlain)
                .stage(config("fan-item"), item,
                        orderId -> List.of("item1:" + orderId, "item2:" + orderId, "item3:" + orderId))
                .build();
        ownedChain = chain;
        chain.start();

        chain.dispatch(orderPlain, "A1");
        awaitTrue("all expanded items delivered", () -> items.size() == 3);
        assertEquals(Set.of("item1:A1", "item2:A1", "item3:A1"), new HashSet<>(items));
    }

    @Test
    void emptyExpansionProducesNoContinuation() throws Exception {
        List<String> items = new CopyOnWriteArrayList<>();
        var item = TaskType.of("fan.item", String.class, String.class,
                (in, ctx) -> { items.add(in); return "item-done"; });
        var orderPlain = TaskType.of("fan.order", String.class, String.class,
                (in, ctx) -> in);

        var chain = ChainedEngine.builder()
                .engineFactory(LocalTaskEngines::local)
                .stage(config("fan-order"), orderPlain)
                .stage(config("fan-item"), item, orderId -> List.of())
                .build();
        ownedChain = chain;
        chain.start();

        chain.dispatch(orderPlain, "A1");
        Thread.sleep(500);
        assertTrue(items.isEmpty(), "empty expansion must not deliver anything");
    }

    @Test
    void startChainJoinCascadesAndGathers() throws Exception {
        var notifyPlain = TaskType.of("chain.notify", String.class, String.class,
                (in, ctx) -> "noted:" + in);
        var orderPlain = TaskType.of("chain.order", String.class, String.class,
                (in, ctx) -> "processed:" + in);

        var chain = ChainedEngine.builder()
                .engineFactory(LocalTaskEngines::local)
                .stage(config(ORDER_Q), orderPlain)
                .stage(config(NOTIFY_Q), notifyPlain, r -> "stage2:" + r)
                .stage(config(AUDIT_Q), auditType, r -> r)
                .build();
        ownedChain = chain;
        chain.start();

        var started = chain.start(orderPlain, "A1");
        var result = started.join(Duration.ofSeconds(10));
        assertEquals(false, result.timedOut());
        assertEquals(3, result.stages().size());
        assertEquals(List.of("processed:A1"), result.stages().get(0).results());
        assertEquals(List.of("noted:stage2:processed:A1"), result.stages().get(1).results());
        assertEquals(List.of("audited"), result.stages().get(2).results());

        String gathered = started.gather(Duration.ofSeconds(5),
                r -> r.stages().stream().map(s -> String.valueOf(s.results())).reduce("", (a, b) -> a + b));
        assertTrue(gathered.contains("noted:stage2:processed:A1"));
    }

    @Test
    void joinTimesOutWithPartialStages() throws Exception {
        var auditEntered = new CountDownLatch(1);
        var releaseAudit = new CountDownLatch(1);
        var slowAudit = TaskType.of("chain.audit", String.class, String.class, (in, ctx) -> {
            auditEntered.countDown();
            releaseAudit.await(10, TimeUnit.SECONDS);
            return "audited";
        });
        var orderPlain = TaskType.of("chain.order", String.class, String.class,
                (in, ctx) -> "processed:" + in);

        var chain = ChainedEngine.builder()
                .engineFactory(LocalTaskEngines::local)
                .stage(config(ORDER_Q), orderPlain)
                .stage(config(AUDIT_Q), slowAudit, r -> r)
                .build();
        ownedChain = chain;
        chain.start();

        var started = chain.start(orderPlain, "A1");
        assertTrue(auditEntered.await(5, TimeUnit.SECONDS));
        var partial = started.join(Duration.ofMillis(150));
        assertEquals(true, partial.timedOut());
        assertEquals(1, partial.stages().size());

        releaseAudit.countDown();
        var complete = started.join(Duration.ofSeconds(10));
        assertEquals(false, complete.timedOut());
        assertEquals(2, complete.stages().size());
    }

    @Test
    void cancelCascadeStopsDownstream() throws Exception {
        var orderEntered = new CountDownLatch(1);
        var releaseOrder = new CountDownLatch(1);
        var notifyPlain = TaskType.of("chain.notify", String.class, String.class,
                (in, ctx) -> "noted:" + in);
        var orderPlain = TaskType.of("chain.order", String.class, String.class, (in, ctx) -> {
            orderEntered.countDown();
            releaseOrder.await(10, TimeUnit.SECONDS);
            return "processed:" + in;
        });

        var chain = ChainedEngine.builder()
                .engineFactory(LocalTaskEngines::local)
                .stage(config(ORDER_Q), orderPlain)
                .stage(config(NOTIFY_Q), notifyPlain, r -> r)
                .build();
        ownedChain = chain;
        chain.start();

        var started = chain.start(orderPlain, "A1");
        assertTrue(orderEntered.await(5, TimeUnit.SECONDS));
        assertEquals(true, started.cancel());
        releaseOrder.countDown();

        var result = started.join(Duration.ofSeconds(10));
        assertEquals(false, result.timedOut());
        assertEquals(1, result.stages().size());
        assertEquals(ForkState.CANCELLED, result.stages().get(0).state());
        Thread.sleep(300);
        assertTrue(auditReceived.isEmpty(), "downstream must never start after cancel");
        assertEquals(true, started.cancel()); // idempotent on a known chain
    }

    @Test
    void unifiedStageModelMainPlusSideEdges() throws Exception {
        List<String> notifyReceived = new CopyOnWriteArrayList<>();
        List<String> smsReceived = new CopyOnWriteArrayList<>();

        var notify = TaskType.of("uni.notify", String.class, String.class,
                (in, ctx) -> { notifyReceived.add(in); return "noted"; });
        var sms = TaskType.of("uni.sms", String.class, String.class,
                (in, ctx) -> { smsReceived.add(in); return "sent"; });
        var deliverPlain = TaskType.of("uni.deliver", String.class, String.class,
                (in, ctx) -> "delivered:" + in);
        var orderPlain = TaskType.of("uni.order", String.class, String.class,
                (in, ctx) -> "processed:" + in);

        var notifyEngine = LocalTaskEngines.local(config("uni-notify"), HandlerRegistry.of(notify));
        var smsEngine = LocalTaskEngines.local(config("uni-sms"), HandlerRegistry.of(sms));

        var deliverStaged = Stage.decorate(deliverPlain,
                NextEdge.notify(smsEngine, sms, r -> "sms:" + r));
        var deliverEngine = LocalTaskEngines.local(config("uni-deliver"), HandlerRegistry.of(deliverStaged.type()));

        var orderEdges = List.of(
                NextEdge.main(deliverEngine, deliverPlain, r -> "deliver-for:" + r),
                NextEdge.notify(notifyEngine, notify, r -> "notify:" + r));
        var orderStaged = Stage.decorate(orderPlain, orderEdges);
        var orderEngine = LocalTaskEngines.local(config("uni-order"), HandlerRegistry.of(orderStaged.type()));

        manager = EngineManager.builder()
                .engine("uni-order", orderEngine)
                .engine("uni-deliver", deliverEngine)
                .engine("uni-notify", notifyEngine)
                .engine("uni-sms", smsEngine)
                .build();
        manager.startAll();

        var orderStageDecl = orderStaged.toStage(orderEngine);
        var chain = ChainedEngine.builder()
                .stage(orderStageDecl)
                .stage(deliverStaged.toStage(deliverEngine))
                .stage(new Stage<>(notifyEngine, notify, List.of()))
                .stage(new Stage<>(smsEngine, sms, List.of()))
                .build();

        var started = chain.start("A1");
        var result = started.join(Duration.ofSeconds(10));
        assertEquals(false, result.timedOut());
        assertEquals(4, result.stages().size());
        assertEquals(List.of("notify:processed:A1"), notifyReceived);
        assertEquals(List.of("sms:delivered:deliver-for:processed:A1"), smsReceived);
    }

    @Test
    void startChainFromHeadValidatesInputType() {
        var t1 = TaskType.of("chain.head", Integer.class, String.class, (in, ctx) -> "x");
        var e1 = LocalTaskEngines.local(config(ORDER_Q), HandlerRegistry.of(t1));
        try {
            var chain = ChainedEngine.builder().stage(new Stage<>(e1, t1, List.of())).build();
            assertThrows(IllegalArgumentException.class, () -> chain.start("not-an-int"));
        } finally {
            e1.close();
        }
    }

    @Test
    void sameTopologyStartsIndependentConcurrentChains() throws Exception {
        var notifyPlain = TaskType.of("chain.notify", String.class, String.class,
                (in, ctx) -> "noted:" + in);
        var orderPlain = TaskType.of("chain.order", String.class, String.class,
                (in, ctx) -> "processed:" + in);

        // one topology, two executions (the Engine/Fork split: ChainedEngine is reusable)
        var chained = ChainedEngine.builder()
                .engineFactory(LocalTaskEngines::local)
                .stage(config(ORDER_Q), orderPlain)
                .stage(config(NOTIFY_Q), notifyPlain, r -> "n:" + r)
                .build();
        ownedChain = chained;
        chained.start();

        var first = chained.start("A1");
        var second = chained.start("B2");
        var firstJoin = first.join(Duration.ofSeconds(10));
        var secondJoin = second.join(Duration.ofSeconds(10));

        assertEquals(false, firstJoin.timedOut());
        assertEquals(false, secondJoin.timedOut());
        assertEquals(List.of("processed:A1"), firstJoin.stages().get(0).results());
        assertEquals(List.of("noted:n:processed:A1"), firstJoin.stages().get(1).results());
        assertEquals(List.of("processed:B2"), secondJoin.stages().get(0).results());
        assertEquals(List.of("noted:n:processed:B2"), secondJoin.stages().get(1).results());
        assertTrue(!first.chainId().equals(second.chainId()));
    }

    @Test
    void nestedChainedEngineAsStageOnlyE2ContinuesToE4() throws Exception {
        List<String> e4Received = new CopyOnWriteArrayList<>();
        List<String> e3Received = new CopyOnWriteArrayList<>();

        var e4Type = TaskType.of("nest.e4", Integer.class, Integer.class,
                (in, ctx) -> { e4Received.add("e4:" + in); return in + 1000; });
        var e2Type = TaskType.of("nest.e2", Integer.class, Integer.class,
                (in, ctx) -> in * 10);
        // child sub-chain: e2 -> e4 (built integrated, serves as one stage engine)
        var child = ChainedEngine.builder()
                .engineFactory(LocalTaskEngines::local)
                .stage(config("nest-e2"), e2Type)
                .stage(config("nest-e4"), e4Type, r -> r)
                .build();
        child.start();

        var e3Type = TaskType.of("nest.e3", Integer.class, Integer.class,
                (in, ctx) -> { e3Received.add("e3:" + in); return in + 100; });
        var e1Plain = TaskType.of("nest.e1", Integer.class, Integer.class,
                (in, ctx) -> in * 2);

        try {
            // parent fans out to the pre-built sub-chain (e2 branch only) and leaf e3
            var parent = ChainedEngine.builder()
                    .engineFactory(LocalTaskEngines::local)
                    .stage(config(ORDER_Q), e1Plain)
                    .stage(List.of(
                            LayerEntry.prebuilt(child, r -> r),
                            new LayerEntry<>(config(NOTIFY_Q), e3Type, r -> r)))
                    .build();
            ownedChain = parent;
            parent.start();

            var started = parent.start(5);
            var joined = started.join(Duration.ofSeconds(10));
            assertEquals(false, joined.timedOut());
            // e4 runs only via the e2 branch; e3 is a leaf side branch
            awaitTrue("e4 received via e2 sub-chain", () -> e4Received.equals(List.of("e4:100")));
            assertEquals(List.of("e3:10"), e3Received);
            assertEquals(3, joined.stages().size());
        } finally {
            child.close();
        }
    }
}
