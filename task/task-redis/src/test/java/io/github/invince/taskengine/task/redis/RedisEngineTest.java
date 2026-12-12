package io.github.invince.taskengine.task.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.github.invince.taskengine.TaskEngines;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.RetryableTaskException;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.codec.jackson.JacksonCodec;
import io.github.invince.taskengine.engine.StandardEngineBackendFactory;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.model.RetryPolicy;
import io.github.invince.taskengine.worker.local.LocalWorkerBackendOps;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import redis.clients.jedis.HostAndPort;

class RedisEngineTest {
    static { System.setProperty("testcontainers.ryuk.disabled", "true"); }

    static final GenericContainer<?> REDIS = createRedis();

    private static GenericContainer<?> createRedis() {
        GenericContainer<?> c = new GenericContainer<>("redis:7-alpine");
        c.setPortBindings(java.util.List.of("16379:6379"));
        return c;
    }

    @BeforeAll static void startRedis() { REDIS.start(); }
    @AfterAll static void stopRedis() { REDIS.stop(); }

    private TaskEngine newEngine(HandlerRegistry registry) {
        EngineConfig config = EngineConfig.builder()
                .queue("orders")
                .role(Role.FULL)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(4)
                .claimTimeout(Duration.ofMillis(100))
                .visibilityTimeout(Duration.ofSeconds(5))
                .joinPollInterval(Duration.ofMillis(20))
                .build();
        var codec = JacksonCodec.cbor();
        Map<String, Class<?>> types = Map.of(
                "demo.double", Integer.class,
                "demo.flaky", String.class);
        var ops = RedisTaskBackendOps.standalone(
                new HostAndPort(REDIS.getHost(), REDIS.getMappedPort(6379)),
                codec, types, types,
                RedisBackendConfig.builder("orders")
                        .visibilityTimeout(Duration.ofSeconds(5))
                        .waitReplicas(0)
                        .promotionInterval(Duration.ofMillis(50))
                        .build());
        var backend = new StandardEngineBackendFactory().of(ops, new LocalWorkerBackendOps());
        return TaskEngines.of(backend, config, registry, codec);
    }

    @Test
    void submitJoinOverRedis() {
        var dbl = TaskType.of("demo.double", Integer.class, Integer.class, (n, ctx) -> n * 2);
        try (TaskEngine engine = newEngine(HandlerRegistry.of(dbl))) {
            engine.start();
            var fork = engine.fork(ForkOptions.defaults("redis-batch"));
            for (int n : List.of(1, 2, 3)) fork.submit(dbl, n);
            fork.seal();
            var joined = fork.join(Duration.ofSeconds(15)).requireAllSucceeded();
            assertEquals(List.of(2, 4, 6),
                    joined.results().stream().map(r -> (Integer) r.value()).toList(),
                    "sequences=" + joined.results().stream().map(r -> r.sequence()).toList());
        }
    }

    @Test
    void retryDelayPromotionOverRedis() {
        AtomicInteger calls = new AtomicInteger();
        var flaky = TaskType.of("demo.flaky", String.class, String.class, (in, ctx) -> {
            if (calls.incrementAndGet() == 1) throw new RetryableTaskException("transient");
            return "ok";
        }).withRetry(RetryPolicy.exponential(3, Duration.ofMillis(50)));
        try (TaskEngine engine = newEngine(HandlerRegistry.of(flaky))) {
            engine.start();
            var fork = engine.fork(ForkOptions.defaults("redis-retry"));
            fork.submit(flaky, "job");
            fork.seal();
            var joined = fork.join(Duration.ofSeconds(15)).requireAllSucceeded();
            assertEquals(2, joined.results().get(0).attempts());
            assertEquals("ok", joined.results().get(0).value());
        }
    }
}
