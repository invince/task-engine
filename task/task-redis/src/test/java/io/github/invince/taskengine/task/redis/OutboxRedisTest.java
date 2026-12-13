package io.github.invince.taskengine.task.redis;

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

    private TaskEngine engine;
    private RedisTaskBackendOps ops;
    private final List<String> notifications = new CopyOnWriteArrayList<>();

    @AfterEach void tearDown() { if (engine != null) engine.close(); }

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
                .queue("outbox-it")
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
        ops = RedisTaskBackendOps.standalone(
                new HostAndPort(REDIS.getHost(), REDIS.getMappedPort(6379)),
                codec, types, types,
                RedisBackendConfig.builder("outbox-it")
                        .visibilityTimeout(Duration.ofSeconds(5))
                        .waitReplicas(0)
                        .promotionInterval(Duration.ofMillis(50))
                        .build());
        var be = new StandardEngineBackendFactory().of(ops, new LocalWorkerBackendOps());
        engine = TaskEngines.of(be, config, HandlerRegistry.of(order, notify), codec);
        engine.start();

        var fork = engine.fork(ForkOptions.defaults("ob-redis-1"));
        var ref = fork.submit(order, "R1");
        fork.seal();
        fork.join(Duration.ofSeconds(15)).requireAllSucceeded();

        awaitTrue("redis relay delivered notification", () -> notifications.size() == 1);
        assertEquals(List.of("order-done:R1"), notifications);
        // relay marks sent after submit ack: pending drains to empty
        awaitTrue("outbox pending drained", () -> ops.pollOutbox(10).isEmpty());
        assertTrue(ref.taskId() != null);
    }
}
