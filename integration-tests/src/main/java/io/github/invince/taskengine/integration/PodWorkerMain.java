package io.github.invince.taskengine.integration;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.TaskEngines;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.codec.jackson.JacksonCodec;
import io.github.invince.taskengine.engine.StandardEngineBackendFactory;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.spi.Codec;
import io.github.invince.taskengine.task.redis.RedisBackendConfig;
import io.github.invince.taskengine.task.redis.RedisTaskBackendOps;
import io.github.invince.taskengine.worker.local.LocalWorkerBackendOps;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import redis.clients.jedis.HostAndPort;

/**
 * Worker program baked into the Pod image for Redis+K8s end-to-end tests.
 * Runs a Redis-backed engine with local in-pod workers and claims tasks
 * published by the submit-side engine. Configuration via env:
 * TASKENGINE_QUEUE (injected by the K8s backend), REDIS_HOST, REDIS_PORT,
 * TASKENGINE_CONCURRENCY. The single handler id must match the submit side:
 * {@code e2e.upper} (String→upper-case String). (The default engine serves
 * exactly one task type.)
 */
public final class PodWorkerMain {

    public static final String UPPER = "e2e.upper";

    private PodWorkerMain() {}

    private static final java.util.concurrent.atomic.AtomicInteger EXECUTIONS = new java.util.concurrent.atomic.AtomicInteger();
    private static final java.util.concurrent.atomic.AtomicInteger IN_FLIGHT = new java.util.concurrent.atomic.AtomicInteger();

    public static HandlerRegistry registry() {
        var upper = TaskType.of(UPPER, String.class, String.class, (in, ctx) -> {
            IN_FLIGHT.incrementAndGet();
            try {
                return handleUpper(in);
            } finally {
                IN_FLIGHT.decrementAndGet();
            }
        });
        return HandlerRegistry.of(upper);
    }

    private static String handleUpper(String in) throws Exception {
            EXECUTIONS.incrementAndGet();
            // Test hook: "slow:<millis>:<text>" sleeps first (kill/reclaim tests),
            // logging execution start so tests can synchronize on pod logs.
            if (in.startsWith("slow:")) {
                String[] parts = in.split(":", 3);
                long millis = Long.parseLong(parts[1]);
                System.out.println("executing:" + in);
                System.out.flush();
                Thread.sleep(millis);
                return parts[2].toUpperCase(java.util.Locale.ROOT);
            }
            return in.toUpperCase(java.util.Locale.ROOT);
    }

    public static void main(String[] args) throws Exception {
        String queue = env("TASKENGINE_QUEUE", "e2e");
        String redisHost = env("REDIS_HOST", "redis");
        int redisPort = Integer.parseInt(env("REDIS_PORT", "6379"));
        int concurrency = Integer.parseInt(env("TASKENGINE_CONCURRENCY", "4"));
        long visibilitySeconds = Long.parseLong(env("TASKENGINE_VISIBILITY_SECONDS", "30"));

        HandlerRegistry registry = registry();
        Codec codec = JacksonCodec.cbor();
        Map<String, Class<?>> inputTypes = new HashMap<>();
        Map<String, Class<?>> resultTypes = new HashMap<>();
        for (String id : registry.typeIds()) {
            inputTypes.put(id, registry.get(id).inputType());
            resultTypes.put(id, registry.get(id).resultType());
        }
        var ops = RedisTaskBackendOps.standalone(
                new HostAndPort(redisHost, redisPort), codec, inputTypes, resultTypes,
                RedisBackendConfig.builder(queue)
                        .visibilityTimeout(Duration.ofSeconds(visibilitySeconds))
                        .waitReplicas(0)
                        .promotionInterval(Duration.ofMillis(50))
                        .build());
        var backend = new StandardEngineBackendFactory().of(ops, new LocalWorkerBackendOps());
        TaskEngine engine = TaskEngines.of(backend, EngineConfig.builder()
                .queue(queue)
                .role(Role.FULL)
                .spawnMode(SpawnMode.EAGER)
                .concurrency(concurrency)
                .claimTimeout(Duration.ofMillis(100))
                .visibilityTimeout(Duration.ofSeconds(visibilitySeconds))
                .joinPollInterval(Duration.ofMillis(10))
                .build(), registry, codec);
        engine.start();
        System.out.println("pod-worker ready queue=" + queue + " redis=" + redisHost + ":" + redisPort);
        System.out.flush();
        // Graceful drain on SIGTERM (GRACEFUL stop): pause claiming, wait
        // for in-flight handlers to finish within the grace budget, then
        // close. The wait MUST happen in the hook thread: returning from
        // the hook lets the JVM halt immediately, before main can drain.
        // (SIGKILL via ABORT/grace-0 skips hooks entirely — by design.)
        long graceSeconds = Long.parseLong(env("TASKENGINE_GRACE_SECONDS", "25"));
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            engine.pause();
            long deadline = System.currentTimeMillis() + graceSeconds * 1000;
            while (System.currentTimeMillis() < deadline) {
                // IN_FLIGHT drops when the handler returns, but the worker
                // still has to apply the terminal plan and ack the delivery
                // (visible as broker PEL in-flight). Closing in between can
                // interrupt that settlement and lose the result — wait for
                // both to drain.
                boolean brokerIdle;
                try {
                    brokerIdle = engine.status().broker().inFlight() == 0;
                } catch (RuntimeException e) {
                    brokerIdle = false;
                }
                if (IN_FLIGHT.get() == 0 && brokerIdle) break;
                try {
                    Thread.sleep(100);
                } catch (InterruptedException e) {
                    break;
                }
            }
            engine.close();
        }));
        if ("ONESHOT".equals(env("TASKENGINE_KIND", "PERMANENT"))) {
            // One-shot pod: exit (Job succeeds) once work has been executed
            // and the broker is idle (nothing ready or in-flight) briefly.
            int idlePolls = 0;
            while (true) {
                var broker = engine.status().broker();
                if (EXECUTIONS.get() > 0 && broker.ready() == 0 && broker.inFlight() == 0) {
                    if (++idlePolls >= 6) break;
                } else {
                    idlePolls = 0;
                }
                Thread.sleep(500);
            }
            engine.close();
            return;
        }
        new CountDownLatch(1).await();
    }

    private static String env(String name, String fallback) {
        String v = System.getenv(name);
        return v == null || v.isBlank() ? fallback : v;
    }
}
