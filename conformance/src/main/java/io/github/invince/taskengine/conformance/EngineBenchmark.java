package io.github.invince.taskengine.conformance;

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
import io.github.invince.taskengine.task.local.LocalTaskEngines;
import io.github.invince.taskengine.task.redis.RedisBackendConfig;
import io.github.invince.taskengine.task.redis.RedisTaskBackendOps;
import io.github.invince.taskengine.worker.local.LocalWorkerBackendOps;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.JedisPool;

/**
 * Throughput baseline harness (not a JUnit test): submits N tiny tasks in
 * one fork, seals, joins; reports submit rate, end-to-end rate and join
 * wall time per (backend, concurrency, fork size).
 *
 * <p>Usage: {@code EngineBenchmark local|redis [host] [port]}
 * Redis mode expects a reachable server (e.g. a throwaway container).
 */
public final class EngineBenchmark {

    private static final TaskType<Integer, Integer> DOUBLE =
            TaskType.of("bench.double", Integer.class, Integer.class, (n, ctx) -> n * 2);

    public static void main(String[] args) {
        String backend = args.length > 0 ? args[0] : "local";
        String host = args.length > 1 ? args[1] : "127.0.0.1";
        int port = args.length > 2 ? Integer.parseInt(args[2]) : 6379;
        for (int concurrency : List.of(1, 4, 16)) {
            for (int size : List.of(1_000, 10_000)) {
                runOnce(backend, host, port, concurrency, size);
            }
        }
    }

    private static void runOnce(String backend, String host, int port, int concurrency, int size) {
        var config = EngineConfig.builder()
                .queue("bench-" + backend + "-" + concurrency + "-" + size)
                .role(Role.FULL)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(concurrency)
                .claimTimeout(Duration.ofMillis(100))
                .visibilityTimeout(Duration.ofSeconds(30))
                .joinPollInterval(Duration.ofMillis(5))
                .build();
        TaskEngine engine;
        JedisPool pool = null;
        if ("redis".equals(backend)) {
            pool = new JedisPool(host, port);
            var codec = JacksonCodec.cbor();
            Map<String, Class<?>> types = Map.of("bench.double", Integer.class);
            var ops = new RedisTaskBackendOps(pool, codec, types, types,
                    RedisBackendConfig.builder(config.queue()).waitReplicas(0).build());
            engine = TaskEngines.of(new StandardEngineBackendFactory().of(ops, new LocalWorkerBackendOps()),
                    config, HandlerRegistry.of(DOUBLE), codec);
        } else {
            engine = LocalTaskEngines.local(config, HandlerRegistry.of(DOUBLE));
        }
        try (engine) {
            engine.start();
            var fork = engine.fork(ForkOptions.builder().name("bench").maxTasks(size + 10).build());
            long submitStart = System.nanoTime();
            for (int i = 0; i < size; i++) fork.submit(DOUBLE, i);
            fork.seal();
            long submitMs = Duration.ofNanos(System.nanoTime() - submitStart).toMillis();
            long joinStart = System.nanoTime();
            var joined = fork.join(Duration.ofMinutes(5)).requireAllSucceeded();
            long joinMs = Duration.ofNanos(System.nanoTime() - joinStart).toMillis();
            long totalMs = submitMs + joinMs;
            System.out.printf("%s concurrency=%d size=%d submitMs=%d joinMs=%d "
                            + "submitRate=%.0f/s e2eRate=%.0f/s results=%d%n",
                    backend, concurrency, size, submitMs, joinMs,
                    1000.0 * size / Math.max(1, submitMs),
                    1000.0 * size / Math.max(1, totalMs),
                    joined.results().size());
        } finally {
            if (pool != null) pool.close();
        }
    }
}
