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

    /**
     * Online restart (GPT P0.2): the engine is already running and a task is
     * sitting in delayed-retry when Redis is bounced. The SAME engine must
     * recover on its own after the broker returns — delayed work promotes,
     * executes on retry and settles, and new submissions are consumed —
     * without any engine restart.
     */
    @Test
    void runningEngineRecoversAfterRedisBounceWithDelayedRetryPending() throws Exception {
        String queue = "chaos-online-" + java.util.UUID.randomUUID().toString().substring(0, 8);
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        var flaky = TaskType.of("chaos.flaky", String.class, String.class, (in, ctx) -> {
            if (in.equals("delayed") && attempts.incrementAndGet() == 1) {
                throw new io.github.invince.taskengine.api.RetryableTaskException("again");
            }
            return "ok:" + in;
        }).withRetry(io.github.invince.taskengine.model.RetryPolicy.fixed(3, Duration.ofSeconds(3)));
        EngineConfig config = EngineConfig.builder()
                .queue(queue)
                .role(Role.FULL)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(2)
                .claimTimeout(Duration.ofMillis(100))
                .visibilityTimeout(Duration.ofSeconds(5))
                .joinPollInterval(Duration.ofMillis(20))
                .build();
        var codec = JacksonCodec.cbor();
        Map<String, Class<?>> types = Map.of("chaos.flaky", String.class);
        var ops = RedisTaskBackendOps.standalone(
                new HostAndPort(REDIS.getHost(), REDIS.getMappedPort(6379)),
                codec, types, types,
                RedisBackendConfig.builder(queue)
                        .visibilityTimeout(Duration.ofSeconds(5))
                        .waitReplicas(0)
                        .promotionInterval(Duration.ofMillis(50))
                        .build());
        var backend = new StandardEngineBackendFactory().of(ops, new LocalWorkerBackendOps());
        TaskEngine engine = TaskEngines.of(backend, config, HandlerRegistry.of(flaky), codec);
        engine.start();
        try {
            // Prove the running engine works before the bounce.
            var warm = engine.fork(ForkOptions.defaults("chaos-online-warm"));
            warm.submit(flaky, "warm");
            warm.seal();
            assertEquals(List.of("ok:warm"), warm.join(Duration.ofSeconds(20))
                    .requireAllSucceeded().results().stream().map(r -> r.value()).toList());

            // Delayed-retry task: first attempt fails, retry due in 3s.
            var fork = engine.fork(ForkOptions.defaults("chaos-online-1"));
            fork.submit(flaky, "delayed");
            fork.seal();
            long attemptDeadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
            while (attempts.get() < 1) {
                if (System.nanoTime() > attemptDeadline) {
                    throw new AssertionError("first attempt never executed, attempts=" + attempts.get()
                            + " status=" + engine.status());
                }
                Thread.sleep(50);
            }

            // Bounce Redis while the retry is pending (due passes while down).
            var docker = REDIS.getDockerClient();
            docker.stopContainerCmd(REDIS.getContainerId()).exec();
            Thread.sleep(4000);
            docker.startContainerCmd(REDIS.getContainerId()).exec();
            pingUntilReady();

            // Same engine, no restart: delayed work promotes and completes.
            var joined = fork.join(Duration.ofSeconds(60)).requireAllSucceeded();
            assertEquals(List.of("ok:delayed"), joined.results().stream().map(r -> r.value()).toList(),
                    "delayed retry must survive the bounce and settle, attempts=" + attempts.get());
            assertEquals(2, attempts.get(), "retry must execute exactly once after recovery");

            // And new work is consumed normally after recovery.
            var after = engine.fork(ForkOptions.defaults("chaos-online-2"));
            after.submit(flaky, "after");
            after.seal();
            assertEquals(List.of("ok:after"), after.join(Duration.ofSeconds(20))
                    .requireAllSucceeded().results().stream().map(r -> r.value()).toList());
        } finally {
            engine.close();
        }
    }

    private void pingUntilReady() throws Exception {
        long readyDeadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (true) {
            try (var jedis = new redis.clients.jedis.Jedis(REDIS.getHost(), REDIS.getMappedPort(6379))) {
                if ("PONG".equals(jedis.ping())) return;
            } catch (RuntimeException notReady) {
                if (System.nanoTime() > readyDeadline) throw notReady;
                Thread.sleep(100);
            }
        }
    }
}
