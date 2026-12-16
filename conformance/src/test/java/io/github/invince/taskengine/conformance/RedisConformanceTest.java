package io.github.invince.taskengine.conformance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.TaskEngines;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.codec.jackson.JacksonCodec;
import io.github.invince.taskengine.engine.StandardEngineBackendFactory;
import io.github.invince.taskengine.api.RetryableTaskException;
import io.github.invince.taskengine.model.RetryPolicy;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.task.redis.RedisBackendConfig;
import io.github.invince.taskengine.task.redis.RedisTaskBackendOps;
import io.github.invince.taskengine.worker.local.LocalWorkerBackendOps;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import io.github.invince.taskengine.api.TaskOptions;
import io.github.invince.taskengine.model.JoinState;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.StreamEntryID;

class RedisConformanceTest extends AbstractEngineConformanceTest {
    static { System.setProperty("testcontainers.ryuk.disabled", "true"); }

    static final GenericContainer<?> REDIS = createRedis();

    private static GenericContainer<?> createRedis() {
        GenericContainer<?> c = new GenericContainer<>("redis:7-alpine");
        c.setPortBindings(List.of("16379:6379"));
        return c;
    }

    @BeforeAll static void startRedis() { REDIS.start(); }
    @AfterAll static void stopRedis() { REDIS.stop(); }

    @Override
    protected String backendName() {
        return "redis";
    }

    @Override
    protected TaskEngine newEngine(String queue, HandlerRegistry registry, int concurrency) {
        var codec = JacksonCodec.cbor();
        Map<String, Class<?>> inputTypes = new HashMap<>();
        Map<String, Class<?>> resultTypes = new HashMap<>();
        for (String id : registry.typeIds()) {
            inputTypes.put(id, registry.get(id).inputType());
            resultTypes.put(id, registry.get(id).resultType());
        }
        var ops = RedisTaskBackendOps.standalone(
                new HostAndPort(REDIS.getHost(), REDIS.getMappedPort(6379)),
                codec, inputTypes, resultTypes,
                RedisBackendConfig.builder(queue)
                        .visibilityTimeout(visibilityTimeout())
                        .waitReplicas(0)
                        .promotionInterval(Duration.ofMillis(50))
                        .build());
        var backend = new StandardEngineBackendFactory().of(ops, new LocalWorkerBackendOps());
        return TaskEngines.of(backend, baseConfig(queue, concurrency), registry, codec);
    }

    /**
     * #16/#25 fencing (docs/03 §13): node A's handler stalls past the visibility
     * timeout; A then dies (close stops its lease renewer, simulating a frozen/
     * crashed worker node). Node B must reclaim the delivery and finish the task
     * exactly once; A's late result afterwards must be fenced out (no second
     * result, no double count). Redis-only: a single-process engine's renewer
     * keeps its own lease alive by design, and the local backend is not shared
     * between engines.
     */
    @Test
    void reclaimedLeaseStaleResultIsFencedOut() throws Exception {
        String queue = queue("fence");
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch secondExecuted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        AtomicInteger executions = new AtomicInteger();
        var slow = TaskType.of("tck.fenced", String.class, String.class, (in, ctx) -> {
            int n = executions.incrementAndGet();
            if (n == 1) {
                firstStarted.countDown();
                // Block through interrupts (A.close interrupts its worker threads):
                // this attempt represents a worker frozen mid-handler.
                boolean released = false;
                while (!released) {
                    try {
                        released = releaseFirst.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                        // keep waiting: frozen worker does not notice
                    }
                }
                return "stale-first";
            }
            secondExecuted.countDown();
            return "fresh-second";
        });
        var registry = HandlerRegistry.of(slow);
        var codec = JacksonCodec.cbor();
        Map<String, Class<?>> inputTypes = Map.of("tck.fenced", String.class);
        Map<String, Class<?>> resultTypes = Map.of("tck.fenced", String.class);
        var pool = new JedisPool(REDIS.getHost(), REDIS.getMappedPort(6379));
        // Shared ops with ownPool=false: closing engine A must not close the pool B uses.
        var ops = new RedisTaskBackendOps(pool, codec, inputTypes, resultTypes,
                RedisBackendConfig.builder(queue)
                        .visibilityTimeout(Duration.ofMillis(800))
                        .waitReplicas(0)
                        .promotionInterval(Duration.ofMillis(50))
                        .build());
        var factory = new StandardEngineBackendFactory();
        java.util.function.Supplier<EngineConfig> config = () -> EngineConfig.builder()
                .queue(queue)
                .role(Role.FULL)
                .spawnMode(SpawnMode.EAGER)
                .concurrency(1)
                .claimTimeout(Duration.ofMillis(100))
                .visibilityTimeout(Duration.ofMillis(800))
                .joinPollInterval(Duration.ofMillis(10))
                .build();
        var engineA = TaskEngines.of(factory.of(ops, new LocalWorkerBackendOps()), config.get(), registry, codec);
        var engineB = TaskEngines.of(factory.of(ops, new LocalWorkerBackendOps()), config.get(), registry, codec);
        try {
            engineA.start();
            var fork = engineA.fork(ForkOptions.defaults("tck-fence"));
            fork.submit(slow, "x");
            fork.seal();
            assertTrue(firstStarted.await(15, TimeUnit.SECONDS), "A handler must be running");
            // A dies: renewer stops, lease idle grows past visibility.
            // B starts only now: starting it earlier races A for the initial
            // claim, and if B's sole worker wins it sits frozen in the handler
            // (concurrency=1) so nobody is left to reclaim (60s timeout on CI).
            engineA.close();
            engineB.start();
            assertTrue(secondExecuted.await(60, TimeUnit.SECONDS),
                    "B must reclaim the delivery and execute the task");
            releaseFirst.countDown();
            // Give A's late completion time to be attempted (and fenced).
            Thread.sleep(700);
            var joined = fork.join(Duration.ofSeconds(15));
            assertEquals(List.of("fresh-second"),
                    joined.results().stream().map(r -> r.value()).toList(),
                    "stale attempt must not append a second result or double-count");
            assertEquals(0, joined.failures().size());
            assertEquals(2, executions.get());
        } finally {
            releaseFirst.countDown();
            try { engineA.close(); } catch (RuntimeException ignored) {}
            try { engineB.close(); } catch (RuntimeException ignored) {}
            pool.close();
        }
    }

    /**
     * Reclaim window (docs/03 §13): B has XAUTOCLAIMed the delivery (PEL
     * ownership transferred, attempt fenced at claim time) but is frozen
     * before onStart registration via the claim hook. In that window the
     * stale owner A must not be able to renew (steal PEL back), settle the
     * task with its stale attempt, or ack-delete B's PEL entry. After the
     * window opens, B registers, executes and settles exactly once.
     */
    @Test
    void reclaimWindowStaleOwnerCannotRenewSettleOrAck() throws Exception {
        String queue = queue("fence-window");
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch aReturned = new CountDownLatch(1);
        CountDownLatch secondExecuted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch bClaimed = new CountDownLatch(1);
        CountDownLatch releaseBClaim = new CountDownLatch(1);
        AtomicInteger executions = new AtomicInteger();
        var slow = TaskType.of("tck.fenced", String.class, String.class, (in, ctx) -> {
            int n = executions.incrementAndGet();
            if (n == 1) {
                firstStarted.countDown();
                boolean released = false;
                while (!released) {
                    try {
                        released = releaseFirst.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                        // frozen worker does not notice
                    }
                }
                aReturned.countDown();
                return "stale-first";
            }
            secondExecuted.countDown();
            return "fresh-second";
        });
        var registry = HandlerRegistry.of(slow);
        var codec = JacksonCodec.cbor();
        Map<String, Class<?>> inputTypes = Map.of("tck.fenced", String.class);
        Map<String, Class<?>> resultTypes = Map.of("tck.fenced", String.class);
        var pool = new JedisPool(REDIS.getHost(), REDIS.getMappedPort(6379));
        var ops = new RedisTaskBackendOps(pool, codec, inputTypes, resultTypes,
                RedisBackendConfig.builder(queue)
                        .visibilityTimeout(Duration.ofMillis(800))
                        .waitReplicas(0)
                        .promotionInterval(Duration.ofMillis(50))
                        .build());
        var factory = new StandardEngineBackendFactory();
        java.util.function.Supplier<EngineConfig> config = () -> EngineConfig.builder()
                .queue(queue)
                .role(Role.FULL)
                .spawnMode(SpawnMode.EAGER)
                .concurrency(1)
                .claimTimeout(Duration.ofMillis(100))
                .visibilityTimeout(Duration.ofMillis(800))
                .joinPollInterval(Duration.ofMillis(10))
                .build();
        var engineA = TaskEngines.of(factory.of(ops, new LocalWorkerBackendOps()), config.get(), registry, codec);
        var engineB = TaskEngines.of(factory.of(ops, new LocalWorkerBackendOps()), config.get(), registry, codec);
        var deliveryA = new java.util.concurrent.atomic.AtomicReference<io.github.invince.taskengine.model.Delivery>();
        var deliveryB = new java.util.concurrent.atomic.AtomicReference<io.github.invince.taskengine.model.Delivery>();
        var armBarrier = new java.util.concurrent.atomic.AtomicBoolean(false);
        RedisTaskBackendOps.afterClaimHookForTest = delivery -> {
            if (deliveryA.compareAndSet(null, delivery)) return;
            if (armBarrier.get()) {
                deliveryB.set(delivery);
                bClaimed.countDown();
                try {
                    releaseBClaim.await(30, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        };
        String streamKey = "iw2:{" + queue + "}:stream:normal";
        try {
            engineA.start();
            var fork = engineA.fork(ForkOptions.defaults("tck-fence-window"));
            fork.submit(slow, "x");
            fork.seal();
            assertTrue(firstStarted.await(15, TimeUnit.SECONDS), "A handler must be running");
            assertTrue(deliveryA.get() != null, "A delivery captured by claim hook");
            engineA.close(); // renewer stops; handler thread stays frozen on releaseFirst
            armBarrier.set(true);
            engineB.start();
            assertTrue(bClaimed.await(60, TimeUnit.SECONDS), "B must reclaim (XAUTOCLAIM) the delivery");
            assertTrue(deliveryB.get() != null, "B delivery captured by claim hook");

            java.util.function.Supplier<String> pelOwner = () -> {
                try (var jedis = new redis.clients.jedis.Jedis(REDIS.getHost(), REDIS.getMappedPort(6379))) {
                    var pending = jedis.xpending(streamKey, "workers",
                            redis.clients.jedis.params.XPendingParams.xPendingParams(
                                    deliveryA.get().deliveryId(), deliveryA.get().deliveryId(), 1));
                    return pending == null || pending.isEmpty() ? null : pending.get(0).getConsumerName();
                }
            };
            assertEquals(deliveryB.get().consumerId(), pelOwner.get(), "PEL ownership must be B's after reclaim");

            // Stale owner tries to renew: must not steal the entry back.
            ops.renew(deliveryA.get());
            assertEquals(deliveryB.get().consumerId(), pelOwner.get(),
                    "stale renew must not steal PEL ownership back from B");

            // Stale owner finishes and tries to settle + ack: both fenced.
            releaseFirst.countDown();
            assertTrue(aReturned.await(15, TimeUnit.SECONDS), "A handler must return its stale result");
            Thread.sleep(700); // let A's worker attempt settle/ack
            assertEquals(deliveryB.get().consumerId(), pelOwner.get(),
                    "stale ack must not delete B's PEL entry");
            var midJoin = fork.join(Duration.ofMillis(100));
            assertTrue(midJoin.results().isEmpty(),
                    "stale result must not settle the fork in the window: " + midJoin);

            // Open the window: B registers, executes and settles exactly once.
            armBarrier.set(false);
            releaseBClaim.countDown();
            assertTrue(secondExecuted.await(60, TimeUnit.SECONDS), "B must execute after registration");
            var joined = fork.join(Duration.ofSeconds(15));
            assertEquals(List.of("fresh-second"),
                    joined.results().stream().map(r -> r.value()).toList(),
                    "B must settle exactly once with its own result: " + joined);
            assertEquals(0, joined.failures().size());
            assertEquals(0, joined.pending(), "nothing may remain pending");
            assertEquals(2, executions.get());
        } finally {
            RedisTaskBackendOps.afterClaimHookForTest = null;
            releaseFirst.countDown();
            releaseBClaim.countDown();
            try { engineA.close(); } catch (RuntimeException ignored) {}
            try { engineB.close(); } catch (RuntimeException ignored) {}
            pool.close();
        }
    }

    /**
     * C22 (docs/04 poison): a corrupt-payload stream entry must be
     * dead-lettered by the claim path (errorCode=POISON) and must not block
     * subsequent valid work on the same queue.
     */
    @Test
    void corruptPayloadDeadLetteredAndQueueNotBlocked() throws Exception {
        var echo = TaskType.of("tck.echo", String.class, String.class, (in, ctx) -> in);
        String queue = queue("poison");
        var engine = tracked(queue, HandlerRegistry.of(echo), 2);
        engine.start();
        // Warm-up task: spawns LAZY workers so the poison entry gets claimed.
        var warm = engine.fork(ForkOptions.defaults("tck-poison-warmup"));
        warm.submit(echo, "warm");
        warm.seal();
        warm.join(Duration.ofSeconds(15)).requireAllSucceeded();
        String streamKey = "iw2:{" + queue + "}:stream:normal";
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("taskId", UUID.randomUUID().toString());
        fields.put("forkId", UUID.randomUUID().toString());
        fields.put("typeId", "tck.echo");
        fields.put("sequence", "999999");
        fields.put("attempt", "0");
        fields.put("priority", "NORMAL");
        fields.put("payloadB64", Base64.getEncoder().encodeToString("garbage-not-cbor{{{".getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        fields.put("retryPolicy", "");
        fields.put("idempotencyKey", "");
        fields.put("deadlineMs", "-1");
        fields.put("submittedAtMs", Long.toString(System.currentTimeMillis()));
        fields.put("traceparent", "");
        fields.put("routeRuleId", "");
        fields.put("routeTarget", "");
        fields.put("routeAtMs", "-1");
        fields.put("tagsJson", "{}");
        try (Jedis jedis = new Jedis(REDIS.getHost(), REDIS.getMappedPort(6379))) {
            jedis.xadd(streamKey, StreamEntryID.NEW_ENTRY, fields);
        }
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (System.nanoTime() < deadline && engine.listDeadLetters(10).isEmpty()) {
            Thread.sleep(50);
        }
        var letters = engine.listDeadLetters(10);
        assertEquals(1, letters.size(), "corrupt delivery must be dead-lettered: " + letters);
        assertEquals("POISON", letters.get(0).error().code());
        assertEquals("tck.echo", letters.get(0).envelope().typeId());
        // Queue not blocked: a valid task still completes.
        var fork = engine.fork(ForkOptions.defaults("tck-after-poison"));
        fork.submit(echo, "ok");
        fork.seal();
        assertEquals(List.of("ok"), fork.join(Duration.ofSeconds(15))
                .requireAllSucceeded().results().stream().map(r -> r.value()).toList());
    }

    /**
     * C25 (docs/08 A16): after retention expiry, join returns EXPIRED
     * (not a timeout or an undefined exception); before expiry results are intact.
     */
    @Test
    void retentionExpiryReturnsExpired() throws Exception {
        var echo = TaskType.of("tck.echo", String.class, String.class, (in, ctx) -> in);
        var engine = tracked(queue("retention"), HandlerRegistry.of(echo), 2);
        engine.start();
        var fork = engine.fork(ForkOptions.builder().name("tck-retention")
                .retention(Duration.ofSeconds(1)).build());
        fork.submit(echo, "x");
        fork.seal();
        assertEquals(List.of("x"), fork.join(Duration.ofSeconds(15))
                .requireAllSucceeded().results().stream().map(r -> r.value()).toList());
        Thread.sleep(2500); // let the 1s retention TTL elapse
        var expired = fork.join(Duration.ofSeconds(10));
        assertEquals(JoinState.EXPIRED, expired.state(),
                "post-retention join must be EXPIRED, got " + expired);
    }

    /**
     * F5 (docs/03 §13): brief Redis unavailability (CLIENT PAUSE partition)
     * must not lose the fork: caller-side submit retries with a fixed
     * idempotency key dedupe to one execution, and the engine's claim loop
     * backs off and recovers once Redis answers again.
     */
    @Test
    void redisPausePartitionEventuallyCompletes() throws Exception {
        java.util.concurrent.atomic.AtomicInteger executions = new java.util.concurrent.atomic.AtomicInteger();
        var echo = TaskType.of("tck.echo", String.class, String.class,
                (in, ctx) -> { executions.incrementAndGet(); return in; });
        var engine = tracked(queue("partition"), HandlerRegistry.of(echo), 2);
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("tck-partition"));
        var opts = TaskOptions.builder().idempotencyKey("partition-task-1").build();
        // Partition Redis for ~3s (auto-unpauses), then submit with caller retry.
        try (Jedis admin = new Jedis(REDIS.getHost(), REDIS.getMappedPort(6379))) {
            admin.sendCommand(redis.clients.jedis.Protocol.Command.CLIENT, "PAUSE", "3000");
        }
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        boolean submitted = false;
        while (!submitted && System.nanoTime() < deadline) {
            try {
                fork.submit(echo, "survived", opts);
                submitted = true;
            } catch (RuntimeException transientFailure) {
                Thread.sleep(200);
            }
        }
        assertTrue(submitted, "submit must eventually succeed after the partition heals");
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(20)).requireAllSucceeded();
        assertEquals(List.of("survived"), joined.results().stream().map(r -> r.value()).toList());
        assertEquals(1, executions.get(),
                "idempotent submit retry must not duplicate execution");
    }

    /**
     * A5/A11/A12: delayed-retry promotion is exactly-once even with two
     * promoter loops racing on the same queue. Direct Redis-level evidence:
     * exactly one promoted stream entry for the retry attempt and the
     * delayed ZSET/HASH drained — executions == 2 alone would not prove it,
     * because terminal fencing at onStart would mask a duplicate promotion.
     */
    @Test
    void delayedPromotionExecutesExactlyOnceUnderRacingPromoters() throws Exception {
        String queue = queue("promote-once");
        AtomicInteger executions = new AtomicInteger();
        var flaky = TaskType.of("tck.promote-flaky", String.class, String.class, (in, ctx) -> {
            if (executions.incrementAndGet() == 1) throw new RetryableTaskException("again");
            return "ok:" + in;
        }).withRetry(RetryPolicy.fixed(3, Duration.ofMillis(150)));
        // Two engines on the same queue => two promotion loops race every ~50ms.
        var engine1 = tracked(queue, HandlerRegistry.of(flaky), 2);
        var engine2 = tracked(queue, HandlerRegistry.of(flaky), 2);
        engine1.start();
        engine2.start();
        var fork = engine1.fork(ForkOptions.defaults("tck-promote-once"));
        var ref = fork.submit(flaky, "x");
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(30)).requireAllSucceeded();
        assertEquals(List.of("ok:x"), joined.results().stream().map(r -> r.value()).toList());
        assertEquals(2, executions.get(), "exactly one failed attempt + one successful retry");
        Thread.sleep(1000); // grace: a duplicate promotion would redeliver within this window
        assertEquals(2, executions.get(), "no extra execution from a duplicate promotion");
        String base = "iw2:{" + queue + "}";
        try (Jedis jedis = new Jedis(REDIS.getHost(), REDIS.getMappedPort(6379))) {
            long taskEntries = 0, retryEntries = 0;
            for (var e : jedis.xrange(base + ":stream:normal",
                    StreamEntryID.MINIMUM_ID, StreamEntryID.MAXIMUM_ID, 1000)) {
                Map<String, String> f = e.getFields();
                if (ref.taskId().value().equals(f.get("taskId"))) {
                    taskEntries++;
                    if ("1".equals(f.get("attempt"))) retryEntries++;
                }
            }
            assertEquals(2, taskEntries, "one initial entry + exactly one promoted entry");
            assertEquals(1, retryEntries, "promotion must XADD the retry envelope exactly once");
            assertEquals(0, jedis.zcard(base + ":delayed"), "delayed ZSET drained");
            assertEquals(0, jedis.hlen(base + ":delayed:data"), "delayed HASH drained");
        }
    }
}
