package io.github.invince.taskengine.conformance;

import static org.junit.jupiter.api.Assertions.assertEquals;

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
import io.github.invince.taskengine.task.redis.RedisBackendConfig;
import io.github.invince.taskengine.task.redis.RedisTaskBackendOps;
import io.github.invince.taskengine.worker.local.LocalWorkerBackendOps;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import redis.clients.jedis.HostAndPort;

/**
 * Chaos: submit while the engine is down, restart the Redis container
 * (AOF replay), then start the engine — queued work must survive and run.
 */
class RedisRestartChaosTest {
    static { System.setProperty("testcontainers.ryuk.disabled", "true"); }

    static final GenericContainer<?> REDIS = createRedis();

    private static GenericContainer<?> createRedis() {
        GenericContainer<?> c = new GenericContainer<>("redis:7-alpine");
        c.withCommand("redis-server", "--appendonly", "yes", "--appendfsync", "always");
        c.setPortBindings(List.of("16379:6379"));
        return c;
    }

    @BeforeAll static void startRedis() { REDIS.start(); }
    @AfterAll static void stopRedis() { REDIS.stop(); }

    @Test
    void queuedWorkSurvivesRedisRestart() throws Exception {
        var dbl = TaskType.of("chaos.double", Integer.class, Integer.class, (n, ctx) -> n * 2);
        EngineConfig config = EngineConfig.builder()
                .queue("chaos-redis")
                .role(Role.FULL)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(2)
                .claimTimeout(Duration.ofMillis(100))
                .visibilityTimeout(Duration.ofSeconds(5))
                .joinPollInterval(Duration.ofMillis(20))
                .build();
        var codec = JacksonCodec.cbor();
        Map<String, Class<?>> types = Map.of("chaos.double", Integer.class);
        var ops = RedisTaskBackendOps.standalone(
                new HostAndPort(REDIS.getHost(), REDIS.getMappedPort(6379)),
                codec, types, types,
                RedisBackendConfig.builder("chaos-redis")
                        .visibilityTimeout(Duration.ofSeconds(5))
                        .waitReplicas(0)
                        .promotionInterval(Duration.ofMillis(50))
                        .build());
        var backend = new StandardEngineBackendFactory().of(ops, new LocalWorkerBackendOps());
        TaskEngine engine = TaskEngines.of(backend, config, HandlerRegistry.of(dbl), codec);

        // submit while down, bounce the broker, then start
        var fork = engine.fork(ForkOptions.defaults("chaos-redis-1"));
        fork.submit(dbl, 21);
        fork.seal();

        // Restart the SAME container (Testcontainers stop() would remove it):
        // docker stop/start preserves the writable layer, so the AOF replays.
        var docker = REDIS.getDockerClient();
        docker.stopContainerCmd(REDIS.getContainerId()).exec();
        docker.startContainerCmd(REDIS.getContainerId()).exec();
        long readyDeadline = System.nanoTime() + java.time.Duration.ofSeconds(15).toNanos();
        while (true) {
            try (var jedis = new redis.clients.jedis.Jedis(REDIS.getHost(), REDIS.getMappedPort(6379))) {
                if ("PONG".equals(jedis.ping())) break;
            } catch (RuntimeException notReady) {
                if (System.nanoTime() > readyDeadline) throw notReady;
                Thread.sleep(100);
            }
        }

        try {
            // stale pooled connections may fail the first fingerprint read; retry start
            long startDeadline = System.nanoTime() + java.time.Duration.ofSeconds(15).toNanos();
            while (true) {
                try {
                    engine.start();
                    break;
                } catch (RuntimeException transientStart) {
                    if (System.nanoTime() > startDeadline) throw transientStart;
                    Thread.sleep(200);
                }
            }
            var joined = fork.join(Duration.ofSeconds(20)).requireAllSucceeded();
            assertEquals(42, joined.results().get(0).value());
        } finally {
            engine.close();
        }
    }
}
