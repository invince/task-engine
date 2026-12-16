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
 * B5 regression gates (docs/13 §9, conformance/conformance-tests.md §7): generous wall-clock
 * bounds at fork sizes where baselined behavior is known, so gross
 * regressions fail CI while normal runner variance does not.
 *
 * <p>The former Redis concurrency>=4 join degradation (~30s per 1k tasks)
 * was root-caused 2026-12-16: supervisor scale-down issued a GRACEFUL stop
 * that the local worker backend implemented as a thread interrupt, aborting
 * in-flight Redis I/O and stranding deliveries in the PEL for the 30s
 * visibility timeout. After the fix (GRACEFUL is cooperative; only ABORT
 * interrupts) Redis c4/500 measures ~2s. The bounds below keep ~4x headroom
 * over the fixed baseline while still catching that 30s regression class.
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
            assertTrue(wallMs < 8_000,
                    "redis conc=4 500-task fork took " + wallMs + "ms (>8s bound; "
                            + "2026-12-16 fixed baseline ~2s, 4x headroom)");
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
            assertTrue(wallMs < 12_000,
                    "local 10k fork took " + wallMs + "ms (>12s bound; 2026-12 baseline ~1.8-3.9s)");
        } finally {
            engine.close();
        }
    }
}
