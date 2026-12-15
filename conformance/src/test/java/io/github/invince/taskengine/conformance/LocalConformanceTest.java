package io.github.invince.taskengine.conformance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.DrainResult;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import io.github.invince.taskengine.model.JoinState;
import io.github.invince.taskengine.model.ResultMode;
import io.github.invince.taskengine.model.RetryPolicy;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.task.local.LocalTaskEngines;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/**
 * Local-only integration cases for TCK gaps that do not need Redis.
 * Promote to AbstractEngineConformanceTest once the Redis backend
 * passes them too (tracked separately).
 */
class LocalConformanceTest extends AbstractEngineConformanceTest {
    @Override
    protected String backendName() {
        return "local";
    }

    @Override
    protected TaskEngine newEngine(String queue, HandlerRegistry registry, int concurrency) {
        return LocalTaskEngines.local(baseConfig(queue, concurrency), registry);
    }

    private EngineConfig config(String queue, int concurrency) {
        return EngineConfig.builder()
                .queue(queue)
                .role(Role.FULL)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(concurrency)
                .claimTimeout(Duration.ofMillis(100))
                .visibilityTimeout(Duration.ofSeconds(5))
                .joinPollInterval(Duration.ofMillis(10))
                .build();
    }





    // #15: drain processes queued work and delayed retries within its window



    // B2 (docs/13 §9): large-fork completion at scale on the local backend —
    // 20k tasks in one fork settle with every result present, well within a
    // generous wall-clock bound (regression smoke, not a tight perf gate).
    @Test
    void largeForkCompletesAtScale() {
        var echo = TaskType.of("tck.echo", Integer.class, Integer.class, (in, ctx) -> in);
        var engine = tracked(queue("bigfork"), HandlerRegistry.of(echo), 4);
        engine.start();
        int n = 20_000;
        long t0 = System.nanoTime();
        var fork = engine.fork(ForkOptions.defaults("tck-bigfork"));
        for (int i = 0; i < n; i++) fork.submit(echo, i);
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(120)).requireAllSucceeded();
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
        assertEquals(n, joined.results().size());
        assertEquals((long) n * (n - 1) / 2,
                joined.results().stream().mapToLong(r -> ((Integer) r.value()).longValue()).sum());
        assertTrue(elapsedMs < 90_000, "20k fork took " + elapsedMs + "ms");
        System.out.println("bigfork " + n + " tasks in " + elapsedMs + "ms");
        // Spot-check sequence ordering at scale.
        assertEquals(0, joined.results().get(0).value());
        assertEquals(n - 1, joined.results().get(n - 1).value());
    }

    // #17: oversized payload is rejected at submit (docs/04 §3.5 hard caps);
    // the local direct-payload path size-checks via LocalCodec.encode estimation.
    @Test
    void oversizedPayloadRejectedAtSubmitAndQueueNotBlocked() {
        var echo = TaskType.of("tck.echo", String.class, String.class, (in, ctx) -> in);
        var engine = trackedEngine(LocalTaskEngines.local(
                EngineConfig.builder().queue(queue("poison")).role(Role.FULL)
                        .spawnMode(SpawnMode.LAZY).concurrency(2)
                        .claimTimeout(Duration.ofMillis(100)).visibilityTimeout(Duration.ofSeconds(5))
                        .joinPollInterval(Duration.ofMillis(10)).maxPayloadBytes(16).build(),
                HandlerRegistry.of(echo)));
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("tck-poison"));
        assertThrows(IllegalArgumentException.class,
                () -> fork.submit(echo, "this-payload-is-far-too-long"));
        fork.submit(echo, "ok");
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(15)).requireAllSucceeded();
        assertEquals(List.of("ok"), joined.results().stream().map(r -> r.value()).toList());
    }

    // #17/#08§5.3: oversized result fails fatal before onSucceed -> DLQ, queue not blocked.
    @Test
    void oversizedResultDeadLettersAndQueueNotBlocked() {
        var sized = TaskType.of("tck.sized", String.class, String.class,
                (in, ctx) -> in.startsWith("big") ? "0123456789".repeat(100) : in);
        var engine = trackedEngine(LocalTaskEngines.local(
                EngineConfig.builder().queue(queue("bigresult")).role(Role.FULL)
                        .spawnMode(SpawnMode.LAZY).concurrency(2)
                        .claimTimeout(Duration.ofMillis(100)).visibilityTimeout(Duration.ofSeconds(5))
                        .joinPollInterval(Duration.ofMillis(10)).maxResultBytes(64).build(),
                HandlerRegistry.of(sized)));
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("tck-bigresult"));
        fork.submit(sized, "big");
        fork.submit(sized, "ok");
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(15), new io.github.invince.taskengine.api.JoinOptions(io.github.invince.taskengine.api.JoinOptions.FailureMode.WAIT_ALL, true, false, false));
        assertEquals(List.of("ok"), joined.results().stream().map(r -> r.value()).toList(),
                "joined state=" + joined.state() + " results=" + joined.results() + " failures=" + joined.failures()
                        + " dlq=" + engine.listDeadLetters(10));
        assertEquals(1, joined.failures().size(), "oversized result must fail: " + joined);
        assertEquals(1, engine.listDeadLetters(10).size());
    }
}
