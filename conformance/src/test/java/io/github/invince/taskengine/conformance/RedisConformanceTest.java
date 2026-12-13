package io.github.invince.taskengine.conformance;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.TaskEngines;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.codec.jackson.JacksonCodec;
import io.github.invince.taskengine.engine.StandardEngineBackendFactory;
import io.github.invince.taskengine.task.redis.RedisBackendConfig;
import io.github.invince.taskengine.task.redis.RedisTaskBackendOps;
import io.github.invince.taskengine.worker.local.LocalWorkerBackendOps;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.testcontainers.containers.GenericContainer;
import redis.clients.jedis.HostAndPort;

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
                        .visibilityTimeout(Duration.ofSeconds(5))
                        .waitReplicas(0)
                        .promotionInterval(Duration.ofMillis(50))
                        .build());
        var backend = new StandardEngineBackendFactory().of(ops, new LocalWorkerBackendOps());
        return TaskEngines.of(backend, baseConfig(queue, concurrency), registry, codec);
    }
}
