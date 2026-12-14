package io.github.invince.taskengine.task.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.EngineManager;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.TaskEngines;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.codec.jackson.JacksonCodec;
import io.github.invince.taskengine.engine.StandardEngineBackendFactory;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.worker.local.LocalWorkerBackendOps;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import redis.clients.jedis.HostAndPort;

class OutboxRedisTest {
    static { System.setProperty("testcontainers.ryuk.disabled", "true"); }

    static final GenericContainer<?> REDIS = createRedis();

    private static GenericContainer<?> createRedis() {
        GenericContainer<?> c = new GenericContainer<>("redis:7-alpine");
        c.setPortBindings(List.of("16379:6379"));
        return c;
    }

    @BeforeAll static void startRedis() { REDIS.start(); }
    @AfterAll static void stopRedis() { REDIS.stop(); }

    static final String ORDER_Q = "outbox-it-order";
    static final String NOTIFY_Q = "outbox-it-notify";

    private EngineManager manager;
    private RedisTaskBackendOps orderOps;
    private final List<String> notifications = new CopyOnWriteArrayList<>();

    @AfterEach void tearDown() { if (manager != null) manager.close(); }

    private EngineConfig configFor(String queue) {
        return EngineConfig.builder()
                .queue(queue)
                .role(Role.FULL)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(2)
                .outboxPollInterval(Duration.ofMillis(50))
                .claimTimeout(Duration.ofMillis(100))
                .visibilityTimeout(Duration.ofSeconds(5))
                .joinPollInterval(Duration.ofMillis(20))
                .build();
    }

    private void awaitTrue(String what, BooleanSupplier cond) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline) {
            if (cond.getAsBoolean()) return;
            Thread.sleep(20);
        }
        throw new AssertionError("condition not met within 10s: " + what);
    }

    @Test
    void handlerEnqueueLandsAtomicallyAndRelaysToNotificationTask() throws Exception {
        var notify = TaskType.of("ob.notify", String.class, String.class, (in, ctx) -> {
            notifications.add(in);
            return "noted";
        });
        var order = TaskType.of("ob.order", String.class, String.class, (in, ctx) -> {
            ctx.outbox().enqueue(notify, "order-done:" + in);
            return "ok";
        });

        EngineConfig config = EngineConfig.builder()
                .queue(ORDER_Q)
                .role(Role.FULL)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(2)
                .outboxPollInterval(Duration.ofMillis(50))
                .claimTimeout(Duration.ofMillis(100))
                .visibilityTimeout(Duration.ofSeconds(5))
                .joinPollInterval(Duration.ofMillis(20))
                .build();
        var codec = JacksonCodec.cbor();
        Map<String, Class<?>> types = Map.of(
                "ob.order", String.class,
                "ob.notify", String.class);
        orderOps = RedisTaskBackendOps.standalone(
                new HostAndPort(REDIS.getHost(), REDIS.getMappedPort(6379)),
                codec, types, types,
                RedisBackendConfig.builder(ORDER_Q)
                        .visibilityTimeout(Duration.ofSeconds(5))
                        .waitReplicas(0)
                        .promotionInterval(Duration.ofMillis(50))
                        .build());
        var orderBe = new StandardEngineBackendFactory().of(orderOps, new LocalWorkerBackendOps());
        var orderEngine = TaskEngines.of(orderBe, config, HandlerRegistry.of(order), codec);

        var notifyOps = RedisTaskBackendOps.standalone(
                new HostAndPort(REDIS.getHost(), REDIS.getMappedPort(6379)),
                codec, types, types,
                RedisBackendConfig.builder(NOTIFY_Q)
                        .visibilityTimeout(Duration.ofSeconds(5))
                        .waitReplicas(0)
                        .promotionInterval(Duration.ofMillis(50))
                        .build());
        var notifyBe = new StandardEngineBackendFactory().of(notifyOps, new LocalWorkerBackendOps());
        var notifyEngine = TaskEngines.of(notifyBe, configFor(NOTIFY_Q), HandlerRegistry.of(notify), codec);

        orderEngine.bindOutboxTarget(notifyEngine);
        manager = EngineManager.builder()
                .engine(ORDER_Q, orderEngine)
                .engine(NOTIFY_Q, notifyEngine)
                .build();
        manager.startAll();

        var fork = orderEngine.fork(ForkOptions.defaults("ob-redis-1"));
        var ref = fork.submit(order, "R1");
        fork.seal();
        fork.join(Duration.ofSeconds(15)).requireAllSucceeded();

        awaitTrue("redis relay delivered notification", () -> notifications.size() == 1);
        assertEquals(List.of("order-done:R1"), notifications);
        // relay marks sent after submit ack: pending drains to empty
        awaitTrue("outbox pending drained", () -> orderOps.pollOutbox(10).isEmpty());
        assertTrue(ref.taskId() != null);
    }

    @Test
    void markOutboxSentRemovesOnlyExactEntryIdMatch() {
        String queue = "outbox-mark-q";
        var codec = JacksonCodec.cbor();
        Map<String, Class<?>> types = Map.of("ob.order", String.class);
        var ops = RedisTaskBackendOps.standalone(
                new HostAndPort(REDIS.getHost(), REDIS.getMappedPort(6379)),
                codec, types, types,
                RedisBackendConfig.builder(queue)
                        .visibilityTimeout(Duration.ofSeconds(5))
                        .waitReplicas(0)
                        .promotionInterval(Duration.ofMillis(50))
                        .build());
        String id1 = "11111111-1111-1111-1111-111111111111";
        String id2 = "22222222-2222-2222-2222-222222222222";
        // Entry 1 comes first and merely *quotes* id2 in its chainId field;
        // substring matching would remove entry 1 when marking id2 sent.
        String raw1 = "{\"entryId\":\"" + id1 + "\",\"sourceTask\":\"t1\",\"sourceFork\":\"f1\","
                + "\"typeId\":\"ob.order\",\"payloadB64\":\"\",\"createdAtMs\":0,\"chainId\":\"" + id2 + "\"}";
        String raw2 = "{\"entryId\":\"" + id2 + "\",\"sourceTask\":\"t2\",\"sourceFork\":\"f1\","
                + "\"typeId\":\"ob.order\",\"payloadB64\":\"\",\"createdAtMs\":0,\"chainId\":\"\"}";
        String key = "iw2:{" + queue + "}:outbox";
        try (var jedis = new redis.clients.jedis.Jedis(REDIS.getHost(), REDIS.getMappedPort(6379))) {
            jedis.del(key);
            jedis.rpush(key, raw1, raw2);
        }
        ops.markOutboxSent(List.of(id2));
        var remaining = ops.pollOutbox(10);
        assertEquals(1, remaining.size());
        assertEquals(id1, remaining.get(0).entryId());
    }
}
