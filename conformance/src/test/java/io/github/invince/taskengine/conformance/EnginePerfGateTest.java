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
import java.util.Map;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import redis.clients.jedis.HostAndPort;

/**
 * B5 regression gates (docs/13 §9, conformance/14 §7): generous wall-clock
 * bounds at fork sizes where baselined behavior is known, so gross
 * regressions fail CI while normal runner variance does not. Known
 * degradation (2026-12-13 baseline): Redis join at concurrency>=4 is
 * ~30s per 1k tasks vs ~1s at concurrency=1 (claim-scan contention,
 * root cause pending) — the bound below leaves ~3x headroom over that
 * degraded baseline while still catching order-of-magnitude collapse.
 * Tighten these bounds when the contention issue is fixed.
 */
class EnginePerfGateTest {
    static { System.setProperty("testcontainers.ryuk.disabled", "true"); }

    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @BeforeAll static void startRedis() { REDIS.start(); }
    @AfterAll static void stopRedis() { REDIS.stop(); }

    private static final TaskType<Integer, Integer> DOUBLE =
            TaskType.of("bench.double", Integer.class, Integer.class, (n, ctx) -> n * 2);

    private EngineConfig config(String queue, int concurrency) {
        return EngineConfig.builder()
                .queue(queue)
                .role(Role.FULL)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(concurrency)
                .claimTimeout(Duration.ofMillis(100))
                .visibilityTimeout(Duration.ofSeconds(30))
                .joinPollInterval(Duration.ofMillis(10))
                .build();
    }

    private TaskEngine redisEngine(EngineConfig cfg) {
        var codec = JacksonCodec.cbor();
        Map<String, Class<?>> types = Map.of("bench.double", Integer.class);
        var ops = RedisTaskBackendOps.standalone(
                new HostAndPort(REDIS.getHost(), REDIS.getMappedPort(6379)),
                codec, types, types,
                RedisBackendConfig.builder(cfg.queue()).waitReplicas(0).build());
        var backend = new StandardEngineBackendFactory().of(ops, new LocalWorkerBackendOps());
        return TaskEngines.of(backend, cfg, HandlerRegistry.of(DOUBLE), codec);
    }

    private long runFork(TaskEngine engine, int size) {
        var fork = engine.fork(ForkOptions.builder().name("perf-gate").maxTasks(size + 10).build());
        long t0 = System.nanoTime();
        for (int i = 0; i < size; i++) fork.submit(DOUBLE, i);
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(120)).requireAllSucceeded();
        long wallMs = Duration.ofNanos(System.nanoTime() - t0).toMillis();
        assertEquals(size, joined.results().size());
        return wallMs;
    }

    @Test
    void redisConcurrencyFourCompletesWithinDegradedBaselineBound() {
        var engine = redisEngine(config("perf-redis-c4", 4));
        engine.start();
        try {
            long wallMs = runFork(engine, 500);
            System.out.println("perf-gate redis c4 500 wallMs=" + wallMs);
            assertTrue(wallMs < 90_000,
                    "redis conc=4 500-task fork took " + wallMs + "ms (>90s bound; "
                            + "2026-12 baseline degraded ~15s at this size, 3x headroom)");
        } finally {
            engine.close();
        }
    }

    @Test
    void localCompletesTenThousandWithinBound() {
        var engine = io.github.invince.taskengine.task.local.LocalTaskEngines.local(
                config("perf-local", 4), HandlerRegistry.of(DOUBLE));
        engine.start();
        try {
            long wallMs = runFork(engine, 10_000);
            System.out.println("perf-gate local c4 10000 wallMs=" + wallMs);
            assertTrue(wallMs < 30_000,
                    "local 10k fork took " + wallMs + "ms (>30s bound; 2026-12 baseline ~1.8s)");
        } finally {
            engine.close();
        }
    }
}
