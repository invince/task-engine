package io.github.invince.taskengine.conformance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.TaskEngines;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.engine.StandardEngineBackendFactory;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.RetryPolicy;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.task.local.LocalTaskBackendOps;
import io.github.invince.taskengine.task.local.LocalCodec;
import io.github.invince.taskengine.worker.local.LocalWorkerBackendOps;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Chaos: kill the executing engine mid-task (abort stop interrupts the
 * handler); a fresh engine over the same backend store must redeliver and
 * complete the task (retry copy survives the kill).
 */
class LocalRestartChaosTest {

    @Test
    void abortedTaskIsRedeliveredAfterEngineRestart() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        var flaky = TaskType.of("chaos.flaky", String.class, String.class, (in, ctx) -> {
            if (attempts.incrementAndGet() == 1) {
                entered.countDown();
                // throws InterruptedException when the engine aborts this worker
                if (!release.await(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("latch timeout");
                }
            }
            return "recovered:" + in;
        }).withRetry(RetryPolicy.exponential(3, Duration.ofMillis(50)));

        EngineConfig config = EngineConfig.builder()
                .queue("chaos-local")
                .role(Role.FULL)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(1)
                .abortOnClose(true)
                .claimTimeout(Duration.ofMillis(100))
                .visibilityTimeout(Duration.ofSeconds(2))
                .joinPollInterval(Duration.ofMillis(10))
                .build();
        var ops = new LocalTaskBackendOps(config.queue(), config.visibilityTimeout());
        var registry = HandlerRegistry.of(flaky);

        TaskEngine first = TaskEngines.of(
                new StandardEngineBackendFactory().of(ops, new LocalWorkerBackendOps()),
                config, registry, new LocalCodec(), List.of());
        first.start();
        var fork = first.fork(ForkOptions.defaults("chaos-1"));
        fork.submit(flaky, "job1");
        fork.seal();
        assertTrue(entered.await(5, TimeUnit.SECONDS), "handler entered");

        first.stop();          // abort: interrupts the blocked handler
        release.countDown();   // in case the interrupt is swallowed anywhere

        TaskEngine second = TaskEngines.of(
                new StandardEngineBackendFactory().of(ops, new LocalWorkerBackendOps()),
                config, registry, new LocalCodec(), List.of());
        try {
            second.start();
            // LAZY demand is submit-driven; this engine never submits (the fork
            // belongs to the first engine), so bootstrap a worker explicitly.
            second.requestWorker(io.github.invince.taskengine.model.WorkerKind.PERMANENT);
            var joined = fork.join(Duration.ofSeconds(15)).requireAllSucceeded();
            assertEquals(List.of("recovered:job1"), joined.results().stream().map(r -> r.value()).toList());
            assertTrue(attempts.get() >= 2, "attempts=" + attempts.get());
        } finally {
            second.close();
            first.close();
        }
    }
}
