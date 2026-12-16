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
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;

/**
 * B3 (docs/04 §1.3, docs/13 §9, conformance-tests §7): Redis round trips per
 * task, measured server-side via INFO commandstats deltas (not wall-clock
 * guessing). The spec target is claim 1 + start 1 + finish 1 + ack 1,
 * pipelineable; the assertion here bounds the real per-task command cost so
 * a future change that multiplies round trips fails CI.
 */
class RedisCommandAccountingTest {
    static { System.setProperty("testcontainers.ryuk.disabled", "true"); }

    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);
    @BeforeAll static void startRedis() { REDIS.start(); }
    @AfterAll static void stopRedis() { REDIS.stop(); }

    private static final TaskType<Integer, Integer> DOUBLE =
            TaskType.of("bench.double", Integer.class, Integer.class, (n, ctx) -> n * 2);

    private static Map<String, Long> commandCalls() {
        Map<String, Long> calls = new LinkedHashMap<>();
        try (Jedis jedis = new Jedis(REDIS.getHost(), REDIS.getMappedPort(6379))) {
            for (String line : jedis.info("commandstats").split("\r\n")) {
                if (!line.startsWith("cmdstat_")) continue;
                String name = line.substring("cmdstat_".length(), line.indexOf(':'));
                for (String part : line.substring(line.indexOf(':') + 1).split(",")) {
                    if (part.startsWith("calls=")) calls.put(name, Long.parseLong(part.substring("calls=".length())));
                }
            }
        }
        return calls;
    }

    private static TaskEngine engine(String queue, int concurrency) {
        var config = EngineConfig.builder()
                .queue(queue).role(Role.FULL).spawnMode(SpawnMode.LAZY).concurrency(concurrency)
                .claimTimeout(Duration.ofMillis(100))
                .visibilityTimeout(Duration.ofSeconds(30))
                .joinPollInterval(Duration.ofMillis(10))
                .build();
        var codec = JacksonCodec.cbor();
        Map<String, Class<?>> types = Map.of("bench.double", Integer.class);
        var ops = RedisTaskBackendOps.standalone(
                new HostAndPort(REDIS.getHost(), REDIS.getMappedPort(6379)), codec, types, types,
                RedisBackendConfig.builder(queue).waitReplicas(0).promotionInterval(Duration.ofMillis(50)).build());
        return TaskEngines.of(new StandardEngineBackendFactory().of(ops, new LocalWorkerBackendOps()),
                config, HandlerRegistry.of(DOUBLE), codec);
    }

    private record Accounting(int size, long joinMs, Map<String, Long> perTask) {}

    private static Accounting run(int concurrency, int size) {
        String queue = "b3-" + UUID.randomUUID().toString().substring(0, 8);
        var before = commandCalls();
        long joinMs;
        try (TaskEngine engine = engine(queue, concurrency)) {
            engine.start();
            var fork = engine.fork(ForkOptions.builder().name("b3").maxTasks(size + 10).build());
            for (int i = 0; i < size; i++) fork.submit(DOUBLE, i);
            fork.seal();
            long t0 = System.nanoTime();
            var joined = fork.join(Duration.ofMinutes(5)).requireAllSucceeded();
            joinMs = Duration.ofNanos(System.nanoTime() - t0).toMillis();
            assertEquals(size, joined.results().size());
        }
        var after = commandCalls();
        Map<String, Long> perTask = new LinkedHashMap<>();
        long total = 0;
        for (var e : after.entrySet()) {
            long delta = e.getValue() - before.getOrDefault(e.getKey(), 0L);
            if (delta > 0) { perTask.put(e.getKey(), delta); total += delta; }
        }
        perTask.put("__total__", total);
        System.out.println("[B3] concurrency=" + concurrency + " size=" + size + " joinMs=" + joinMs
                + " per-task commands=" + perTask);
        return new Accounting(size, joinMs, perTask);
    }

    @Test
    void roundTripsPerTaskAreBoundedAndDoNotDegradeWithConcurrency() {
        run(1, 100); // warm-up (group creation, lazy spawn)
        Accounting c1 = run(1, 300);
        Accounting c4 = run(4, 300);
        double perTaskC1 = c1.perTask().get("__total__") / (double) c1.size();
        double perTaskC4 = c4.perTask().get("__total__") / (double) c4.size();
        System.out.printf("[B3] per-task total: c1=%.1f c4=%.1f%n", perTaskC1, perTaskC4);
        // Measured 2026-12-16 after the graceful-stop fix: c1 ~57, c4 ~59
        // commands/task. Before the fix c4 was ~215 (a stopped-mid-delivery
        // worker stranded tasks in the PEL for the 30s visibility timeout).
        assertTrue(perTaskC1 < 70, "c1 per-task Redis commands too high: " + perTaskC1);
        assertTrue(perTaskC4 < 90, "c4 per-task Redis commands too high: " + perTaskC4);
        assertTrue(c4.joinMs() < 5_000,
                "c4 join must not wait for PEL reclaim after the graceful-stop fix: " + c4.joinMs() + "ms");
    }
}
