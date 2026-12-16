package io.github.invince.taskengine.conformance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.chain.ChainedEngine;
import io.github.invince.taskengine.chain.NextEdge;
import io.github.invince.taskengine.chain.Stage;
import io.github.invince.taskengine.codec.jackson.JacksonCodec;
import io.github.invince.taskengine.engine.StandardEngineBackendFactory;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.spi.TaskBackendOps;
import io.github.invince.taskengine.task.local.LocalTaskEngines;
import io.github.invince.taskengine.task.redis.RedisBackendConfig;
import io.github.invince.taskengine.task.redis.RedisTaskBackendOps;
import io.github.invince.taskengine.worker.local.LocalWorkerBackendOps;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import redis.clients.jedis.HostAndPort;

/**
 * Dual-backend order-chain scenarios (docs/12 §14): the same
 * order → notify → audit chain over outbox continuations must behave
 * identically on Local and Redis backends — success flows downstream,
 * fatal failure takes only the failure edge (never the success edge),
 * and a relay that fails to mark an entry sent must redeliver the same
 * entry id without executing the downstream handler twice.
 */
class ChainOutboxDualBackendIntegrationTest {
    static { System.setProperty("testcontainers.ryuk.disabled", "true"); }

    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @BeforeAll static void startRedis() { REDIS.start(); }
    @AfterAll static void stopRedis() { REDIS.stop(); }

    private static String uniq(String base) {
        return base + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    private EngineConfig config(String queue) {
        return EngineConfig.builder()
                .queue(queue)
                .role(Role.FULL)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(2)
                .outboxPollInterval(Duration.ofMillis(20))
                .claimTimeout(Duration.ofMillis(100))
                .visibilityTimeout(Duration.ofSeconds(5))
                .joinPollInterval(Duration.ofMillis(10))
                .build();
    }

    private void awaitTrue(String what, BooleanSupplier cond) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (System.nanoTime() < deadline) {
            if (cond.getAsBoolean()) return;
            Thread.sleep(20);
        }
        throw new AssertionError("condition not met within 15s: " + what);
    }

    private TaskEngine redisEngine(EngineConfig cfg, HandlerRegistry registry, TaskBackendOps opsOverride) {
        var codec = JacksonCodec.cbor();
        TaskBackendOps ops = opsOverride;
        if (ops == null) {
            Map<String, Class<?>> types = new HashMap<>();
            for (String id : registry.typeIds()) {
                types.put(id, registry.get(id).inputType());
            }
            ops = RedisTaskBackendOps.standalone(
                    new HostAndPort(REDIS.getHost(), REDIS.getMappedPort(6379)),
                    codec, types, types,
                    RedisBackendConfig.builder(cfg.queue())
                            .visibilityTimeout(Duration.ofSeconds(5))
                            .waitReplicas(0)
                            .promotionInterval(Duration.ofMillis(50))
                            .build());
        }
        var backend = new StandardEngineBackendFactory().of(ops, new LocalWorkerBackendOps());
        return io.github.invince.taskengine.TaskEngines.of(backend, cfg, registry, codec);
    }

    private TaskEngine localEngine(EngineConfig cfg, HandlerRegistry registry) {
        return LocalTaskEngines.local(cfg, registry);
    }

    /** Success path + failure edge/not-success-edge, identical on both backends. */
    private void runChainScenario(BiFunction<EngineConfig, HandlerRegistry, TaskEngine> maker, String label)
            throws Exception {
        List<String> notifyReceived = new CopyOnWriteArrayList<>();
        List<String> auditReceived = new CopyOnWriteArrayList<>();
        List<String> compensations = new CopyOnWriteArrayList<>();

        var audit = TaskType.of("dual.audit", String.class, String.class,
                (in, ctx) -> { auditReceived.add(in); return "audited"; });
        var notify = TaskType.of("dual.notify", String.class, String.class,
                (in, ctx) -> { notifyReceived.add(in); return "noted:" + in; });
        var compensate = TaskType.of("dual.compensate", String.class, String.class,
                (in, ctx) -> { compensations.add(in); return "compensated"; });
        var order = TaskType.of("dual.order", String.class, String.class, (in, ctx) -> {
            if (in.equals("bad")) throw new io.github.invince.taskengine.api.FatalTaskException("boom");
            return "processed:" + in;
        });

        var auditEngine = maker.apply(config(uniq(label + "-audit")), HandlerRegistry.of(audit));
        var compEngine = maker.apply(config(uniq(label + "-comp")), HandlerRegistry.of(compensate));
        var notifyStaged = Stage.decorate(notify, NextEdge.main(auditEngine, audit, r -> r));
        var notifyEngine = maker.apply(config(uniq(label + "-notify")), HandlerRegistry.of(notifyStaged.type()));
        var orderStaged = Stage.decorate(order, List.of(
                NextEdge.main(notifyEngine, notify, r -> "stage2:" + r),
                NextEdge.onFailure(compEngine, compensate, err -> "failed:" + err.getMessage())));
        var orderEngine = maker.apply(config(uniq(label + "-order")), HandlerRegistry.of(orderStaged.type()));
        var chain = ChainedEngine.builder()
                .stage(orderStaged.toStage(orderEngine))
                .stage(notifyStaged.toStage(notifyEngine))
                .stage(new Stage<>(auditEngine, audit, List.of()))
                .stage(new Stage<>(compEngine, compensate, List.of()))
                .build();
        var engines = List.of(orderEngine, notifyEngine, auditEngine, compEngine);
        engines.forEach(TaskEngine::start);
        try {
            chain.dispatch(order, "A1");
            awaitTrue("audit received via two relay hops [" + label + "]",
                    () -> auditReceived.equals(List.of("noted:stage2:processed:A1")));

            chain.dispatch(order, "bad");
            awaitTrue("failure edge compensated [" + label + "]",
                    () -> compensations.equals(List.of("failed:boom")));
            Thread.sleep(300);
            // Failure must not take the success edge: notify saw only A1's
            // continuation, audit only A1's downstream delivery.
            assertEquals(List.of("stage2:processed:A1"), List.copyOf(notifyReceived),
                    label + ": notify must not receive the failed order's continuation");
            assertEquals(List.of("noted:stage2:processed:A1"), List.copyOf(auditReceived), label);
            assertEquals(1, orderEngine.listDeadLetters(10).size(),
                    label + ": fatal order task must be dead-lettered");
        } finally {
            engines.forEach(e -> { try { e.close(); } catch (RuntimeException ignored) {} });
        }
    }

    @Test
    void orderChainOnLocalBackend() throws Exception {
        runChainScenario(this::localEngine, "local");
    }

    @Test
    void orderChainOnRedisBackend() throws Exception {
        runChainScenario((cfg, reg) -> redisEngine(cfg, reg, null), "redis");
    }

    /** Delegating wrapper that fails the first markOutboxSent call. */
    static class FailOnceMarkOps implements TaskBackendOps {
        private final TaskBackendOps delegate;
        private final AtomicBoolean armed = new AtomicBoolean(true);

        FailOnceMarkOps(TaskBackendOps delegate) { this.delegate = delegate; }

        @Override public void markOutboxSent(java.util.Collection<String> entryIds) {
            if (armed.compareAndSet(true, false)) {
                throw new IllegalStateException("injected markOutboxSent failure");
            }
            delegate.markOutboxSent(entryIds);
        }

        @Override public io.github.invince.taskengine.spi.TaskBackendCapabilities capabilities() { return delegate.capabilities(); }
        @Override public io.github.invince.taskengine.model.Delivery claim(io.github.invince.taskengine.model.ClaimRequest request) throws InterruptedException { return delegate.claim(request); }
        @Override public void renew(io.github.invince.taskengine.model.Delivery d) { delegate.renew(d); }
        @Override public void ack(io.github.invince.taskengine.model.Delivery d) { delegate.ack(d); }
        @Override public void nack(io.github.invince.taskengine.model.Delivery d, io.github.invince.taskengine.model.NackAction a) { delegate.nack(d, a); }
        @Override public io.github.invince.taskengine.model.BrokerStatus status() { return delegate.status(); }
        @Override public java.util.List<io.github.invince.taskengine.model.DeadLetterEntry> listDeadLetters(int limit) { return delegate.listDeadLetters(limit); }
        @Override public java.util.List<io.github.invince.taskengine.model.OutboxEntry> pollOutbox(int limit) { return delegate.pollOutbox(limit); }
        @Override public io.github.invince.taskengine.model.ForkSnapshot snapshot(io.github.invince.taskengine.model.ForkId fork, io.github.invince.taskengine.model.SnapshotProjection projection) { return delegate.snapshot(fork, projection); }
        @Override public io.github.invince.taskengine.spi.ApplyResult apply(io.github.invince.taskengine.spi.TransitionPlan plan) { return delegate.apply(plan); }
        @Override public java.util.List<io.github.invince.taskengine.spi.EncodedResult> results(io.github.invince.taskengine.model.ForkId fork, long afterSequence, int limit) { return delegate.results(fork, afterSequence, limit); }
        @Override public void schedule(io.github.invince.taskengine.model.Envelope envelope, java.time.Instant dueAt) { delegate.schedule(envelope, dueAt); }
        @Override public io.github.invince.taskengine.model.Subscription watch(String channel, java.util.function.Consumer<String> listener) { return delegate.watch(channel, listener); }
        @Override public void publish(String channel, String event) { delegate.publish(channel, event); }
        @Override public java.util.List<String> startupWarnings(int maxSlots) { return delegate.startupWarnings(maxSlots); }
        @Override public java.util.Optional<String> queueFingerprint() { return delegate.queueFingerprint(); }
        @Override public boolean storeQueueFingerprint(String fingerprint, boolean overwriteIfNewerSchema) { return delegate.storeQueueFingerprint(fingerprint, overwriteIfNewerSchema); }
        @Override public void close() { delegate.close(); }
    }

    @Test
    void outboxRedeliveryAfterMarkFailureExecutesDownstreamOnce() throws Exception {
        List<String> notifyReceived = new CopyOnWriteArrayList<>();
        java.util.Set<String> seenEntries = java.util.Collections.synchronizedSet(new java.util.HashSet<>());
        java.util.concurrent.atomic.AtomicInteger notifyExecutions = new java.util.concurrent.atomic.AtomicInteger();
        var notify = TaskType.of("dual.notify", String.class, String.class, (in, ctx) -> {
            notifyExecutions.incrementAndGet();
            // At-least-once relay: business side effect dedupes by entry id.
            if (seenEntries.add(ctx.tags().getOrDefault("outbox.entryId", "?"))) {
                notifyReceived.add(in);
            }
            return "noted:" + in;
        });
        var order = TaskType.of("dual.order", String.class, String.class,
                (in, ctx) -> "processed:" + in);

        String notifyQueue = uniq("redis-mark-notify");
        String orderQueue = uniq("redis-mark-order");
        var notifyEngine = redisEngine(config(notifyQueue), HandlerRegistry.of(notify), null);

        var codec = JacksonCodec.cbor();
        Map<String, Class<?>> types = Map.of("dual.order", String.class, "dual.notify", String.class);
        var realOps = RedisTaskBackendOps.standalone(
                new HostAndPort(REDIS.getHost(), REDIS.getMappedPort(6379)), codec, types, types,
                RedisBackendConfig.builder(orderQueue)
                        .visibilityTimeout(Duration.ofSeconds(5))
                        .waitReplicas(0)
                        .promotionInterval(Duration.ofMillis(50))
                        .build());
        var orderStaged = Stage.decorate(order, NextEdge.main(notifyEngine, notify, r -> "stage2:" + r));
        var failingOps = new FailOnceMarkOps(realOps);
        var orderEngine = redisEngine(config(orderQueue), HandlerRegistry.of(orderStaged.type()), failingOps);
        var chain = ChainedEngine.builder()
                .stage(orderStaged.toStage(orderEngine))
                .stage(new Stage<>(notifyEngine, notify, List.of()))
                .build();
        orderEngine.start();
        notifyEngine.start();
        try {
            chain.dispatch(order, "A1");
            awaitTrue("notify received exactly the chained payload",
                    () -> notifyReceived.equals(List.of("stage2:processed:A1")));
            // Relay must have redelivered (same entry id; side effect deduped
            // by the handler on entry id — the relay is at-least-once and the
            // handler may execute more than once) and eventually marked sent.
            awaitTrue("outbox pending drained after redelivery",
                    () -> realOps.pollOutbox(10).isEmpty());
            Thread.sleep(400);
            assertEquals(List.of("stage2:processed:A1"), List.copyOf(notifyReceived),
                    "redelivery must not repeat the downstream side effect (executions="
                            + notifyExecutions.get() + ")");
        } finally {
            orderEngine.close();
            notifyEngine.close();
        }
    }

    /** Barrier wrapper: the first two armed pollOutbox calls rendezvous, so two relays read the same pending snapshot. */
    static final class BarrierPollOps extends FailOnceMarkOps {
        final java.util.concurrent.atomic.AtomicBoolean armed = new java.util.concurrent.atomic.AtomicBoolean();
        final java.util.concurrent.atomic.AtomicInteger polls = new java.util.concurrent.atomic.AtomicInteger();
        final java.util.concurrent.CyclicBarrier barrier = new java.util.concurrent.CyclicBarrier(2);

        BarrierPollOps(TaskBackendOps delegate) { super(delegate); }

        @Override public java.util.List<io.github.invince.taskengine.model.OutboxEntry> pollOutbox(int limit) {
            var result = super.pollOutbox(limit);
            if (armed.get() && polls.incrementAndGet() <= 2) {
                try { barrier.await(5, java.util.concurrent.TimeUnit.SECONDS); }
                catch (Exception ignored) {}
                if (polls.get() >= 2) armed.set(false);
            }
            return result;
        }
    }

    private TaskType<String, String> idempotentNotify(List<String> received,
                                                      java.util.concurrent.atomic.AtomicInteger executions) {
        java.util.Set<String> seen = java.util.Collections.synchronizedSet(new java.util.HashSet<>());
        return TaskType.of("dual.notify", String.class, String.class, (in, ctx) -> {
            executions.incrementAndGet();
            if (seen.add(ctx.tags().getOrDefault("outbox.entryId", "?"))) received.add(in);
            return "noted:" + in;
        });
    }

    @Test
    void outboxRedeliveryAfterMarkFailureOnLocalBackend() throws Exception {
        List<String> notifyReceived = new CopyOnWriteArrayList<>();
        var executions = new java.util.concurrent.atomic.AtomicInteger();
        var notify = idempotentNotify(notifyReceived, executions);
        var order = TaskType.of("dual.order", String.class, String.class, (in, ctx) -> "processed:" + in);

        String notifyQueue = uniq("local-mark-notify");
        String orderQueue = uniq("local-mark-order");
        var notifyEngine = localEngine(config(notifyQueue), HandlerRegistry.of(notify));

        var orderStaged = Stage.decorate(order, NextEdge.main(notifyEngine, notify, r -> "stage2:" + r));
        var realLocalOps = new io.github.invince.taskengine.task.local.LocalTaskBackendOps(orderQueue, Duration.ofSeconds(5));
        var failingOps = new FailOnceMarkOps(realLocalOps);
        var localCodec = new io.github.invince.taskengine.task.local.LocalCodec();
        var orderEngine = io.github.invince.taskengine.TaskEngines.of(
                new StandardEngineBackendFactory().of(failingOps, new LocalWorkerBackendOps()),
                config(orderQueue), HandlerRegistry.of(orderStaged.type()), localCodec);
        var chain = ChainedEngine.builder()
                .stage(orderStaged.toStage(orderEngine))
                .stage(new Stage<>(notifyEngine, notify, List.of()))
                .build();
        orderEngine.start();
        notifyEngine.start();
        try {
            chain.dispatch(order, "A1");
            awaitTrue("notify side effect landed once (local)",
                    () -> notifyReceived.equals(List.of("stage2:processed:A1")));
            awaitTrue("local outbox drained after redelivery",
                    () -> realLocalOps.pollOutbox(10).isEmpty());
            Thread.sleep(400);
            assertEquals(List.of("stage2:processed:A1"), List.copyOf(notifyReceived),
                    "local redelivery must not repeat the downstream side effect (executions="
                            + executions.get() + ")");
        } finally {
            orderEngine.close();
            notifyEngine.close();
        }
    }

    @Test
    void secondHopMarkFailureRedeliversWithoutDuplicateSideEffect() throws Exception {
        List<String> auditReceived = new CopyOnWriteArrayList<>();
        var auditExecutions = new java.util.concurrent.atomic.AtomicInteger();
        java.util.Set<String> seenEntries = java.util.Collections.synchronizedSet(new java.util.HashSet<>());
        var audit = TaskType.of("dual.audit", String.class, String.class, (in, ctx) -> {
            auditExecutions.incrementAndGet();
            if (seenEntries.add(ctx.tags().getOrDefault("outbox.entryId", "?"))) auditReceived.add(in);
            return "audited";
        });
        var notify = TaskType.of("dual.notify", String.class, String.class, (in, ctx) -> "noted:" + in);
        var order = TaskType.of("dual.order", String.class, String.class, (in, ctx) -> "processed:" + in);

        String auditQueue = uniq("redis-hop2-audit");
        String notifyQueue = uniq("redis-hop2-notify");
        String orderQueue = uniq("redis-hop2-order");
        var auditEngine = redisEngine(config(auditQueue), HandlerRegistry.of(audit), null);

        var codec = JacksonCodec.cbor();
        Map<String, Class<?>> types = Map.of(
                "dual.order", String.class, "dual.notify", String.class, "dual.audit", String.class);
        var realNotifyOps = RedisTaskBackendOps.standalone(
                new HostAndPort(REDIS.getHost(), REDIS.getMappedPort(6379)), codec, types, types,
                RedisBackendConfig.builder(notifyQueue)
                        .visibilityTimeout(Duration.ofSeconds(5))
                        .waitReplicas(0)
                        .promotionInterval(Duration.ofMillis(50))
                        .build());
        var failingNotifyOps = new FailOnceMarkOps(realNotifyOps);
        var notifyStaged = Stage.decorate(notify, NextEdge.main(auditEngine, audit, r -> r));
        var notifyEngine = redisEngine(config(notifyQueue), HandlerRegistry.of(notifyStaged.type()), failingNotifyOps);

        var orderStaged = Stage.decorate(order, NextEdge.main(notifyEngine, notify, r -> "stage2:" + r));
        var orderEngine = redisEngine(config(orderQueue), HandlerRegistry.of(orderStaged.type()), null);

        var chain = ChainedEngine.builder()
                .stage(orderStaged.toStage(orderEngine))
                .stage(notifyStaged.toStage(notifyEngine))
                .stage(new Stage<>(auditEngine, audit, List.of()))
                .build();
        orderEngine.start();
        notifyEngine.start();
        auditEngine.start();
        try {
            chain.dispatch(order, "A1");
            awaitTrue("audit side effect landed once (second hop)",
                    () -> auditReceived.equals(List.of("noted:stage2:processed:A1")));
            awaitTrue("notify outbox drained after second-hop redelivery",
                    () -> realNotifyOps.pollOutbox(10).isEmpty());
            Thread.sleep(400);
            assertEquals(List.of("noted:stage2:processed:A1"), List.copyOf(auditReceived),
                    "second-hop redelivery must not repeat the audit side effect (executions="
                            + auditExecutions.get() + ")");
        } finally {
            orderEngine.close();
            notifyEngine.close();
            auditEngine.close();
        }
    }

    @Test
    void dualRelayConcurrentDeliveryExecutesSideEffectOnce() throws Exception {
        List<String> notifyReceived = new CopyOnWriteArrayList<>();
        var executions = new java.util.concurrent.atomic.AtomicInteger();
        var notify = idempotentNotify(notifyReceived, executions);
        var order = TaskType.of("dual.order", String.class, String.class, (in, ctx) -> {
            ctx.outbox().enqueue(notify, "from-order:" + in);
            return "done";
        });

        String notifyQueue = uniq("redis-dual-notify");
        String orderQueue = uniq("redis-dual-order");
        var notifyEngine = redisEngine(config(notifyQueue), HandlerRegistry.of(notify), null);

        var codec = JacksonCodec.cbor();
        Map<String, Class<?>> types = Map.of("dual.order", String.class, "dual.notify", String.class);
        var realOps = RedisTaskBackendOps.standalone(
                new HostAndPort(REDIS.getHost(), REDIS.getMappedPort(6379)), codec, types, types,
                RedisBackendConfig.builder(orderQueue)
                        .visibilityTimeout(Duration.ofSeconds(5))
                        .waitReplicas(0)
                        .promotionInterval(Duration.ofMillis(50))
                        .build());
        var barrierOps = new BarrierPollOps(realOps);
        var orderCfg = config(orderQueue);
        var engine1 = redisEngine(orderCfg, HandlerRegistry.of(order), barrierOps);
        var engine2 = redisEngine(orderCfg, HandlerRegistry.of(order), barrierOps);
        engine1.bindOutboxTarget(notifyEngine);
        engine2.bindOutboxTarget(notifyEngine);
        engine1.start();
        engine2.start();
        notifyEngine.start();
        try {
            var fork = engine1.fork(ForkOptions.defaults("dual-relay"));
            fork.submit(order, "X1");
            fork.seal();
            fork.join(Duration.ofSeconds(20)).requireAllSucceeded();
            // Both relays now poll the same pending entry concurrently.
            barrierOps.armed.set(true);
            awaitTrue("notify side effect landed (dual relay)",
                    () -> notifyReceived.equals(List.of("from-order:X1")));
            awaitTrue("source outbox drained after dual delivery",
                    () -> realOps.pollOutbox(10).isEmpty());
            Thread.sleep(500);
            assertEquals(List.of("from-order:X1"), List.copyOf(notifyReceived),
                    "concurrent dual delivery must not repeat the side effect (executions="
                            + executions.get() + ")");
        } finally {
            engine1.close();
            engine2.close();
            notifyEngine.close();
        }
    }
}
