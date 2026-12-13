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
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisPool;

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
            engineB.start();
            // Keep B out of the initial claim race: A must win the delivery.
            engineB.pause();
            var fork = engineA.fork(ForkOptions.defaults("tck-fence"));
            fork.submit(slow, "x");
            fork.seal();
            assertTrue(firstStarted.await(15, TimeUnit.SECONDS), "A handler must be running");
            // A dies: renewer stops, lease idle grows past visibility.
            engineA.close();
            engineB.resume();
            assertTrue(secondExecuted.await(20, TimeUnit.SECONDS),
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
}
