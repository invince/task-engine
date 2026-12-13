package io.github.invince.taskengine.task.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.TaskEngines;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.FatalTaskException;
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
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import redis.clients.jedis.HostAndPort;

class DLQRedisTest {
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

    @AfterEach void tearDown() { if (engine != null) engine.close(); }

    @Test
    void deadLettersAreReadableFromRedisStream() {
        var bad = TaskType.of("dlq.bad", String.class, String.class,
                (in, ctx) -> { throw new FatalTaskException("boom-redis"); });
        EngineConfig config = EngineConfig.builder()
                .queue("dlq-it")
                .role(Role.FULL)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(2)
                .claimTimeout(Duration.ofMillis(100))
                .visibilityTimeout(Duration.ofSeconds(5))
                .joinPollInterval(Duration.ofMillis(20))
                .build();
        var codec = JacksonCodec.cbor();
        Map<String, Class<?>> types = Map.of("dlq.bad", String.class);
        var ops = RedisTaskBackendOps.standalone(
                new HostAndPort(REDIS.getHost(), REDIS.getMappedPort(6379)),
                codec, types, types,
                RedisBackendConfig.builder("dlq-it")
                        .visibilityTimeout(Duration.ofSeconds(5))
                        .waitReplicas(0)
                        .promotionInterval(Duration.ofMillis(50))
                        .build());
        var be = new StandardEngineBackendFactory().of(ops, new LocalWorkerBackendOps());
        engine = TaskEngines.of(be, config, HandlerRegistry.of(bad), codec);
        engine.start();

        var fork = engine.fork(ForkOptions.defaults("dlq-redis-1"));
        fork.submit(bad, "payload-9");
        fork.seal();
        assertEquals(1, fork.join(Duration.ofSeconds(15)).failures().size());

        var entries = ops.listDeadLetters(10);
        assertEquals(1, entries.size());
        var entry = entries.get(0);
        assertEquals("dlq.bad", entry.envelope().typeId());
        assertEquals("payload-9", entry.envelope().payload());
        assertEquals("boom-redis", entry.error().message());
        assertTrue(entry.error().type().contains("FatalTaskException"), entry.error().type());
        assertNotNull(entry.deadAt());
        assertEquals(entries, engine.listDeadLetters(10));
    }
}
