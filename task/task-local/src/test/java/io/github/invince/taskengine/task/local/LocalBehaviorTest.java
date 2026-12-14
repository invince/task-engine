package io.github.invince.taskengine.task.local;

import io.github.invince.taskengine.api.FatalTaskException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.TaskEngines;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.ForkClosedException;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.JoinOptions;
import io.github.invince.taskengine.model.JoinState;
import io.github.invince.taskengine.api.Priority;
import io.github.invince.taskengine.model.ResultMode;
import io.github.invince.taskengine.api.RetryableTaskException;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.TaskOptions;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.engine.StandardEngineBackendFactory;
import io.github.invince.taskengine.model.RetryPolicy;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.worker.local.LocalWorkerBackendOps;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class LocalBehaviorTest {
    private TaskEngine engine;

    @AfterEach void tearDown() { if (engine != null) engine.close(); }

    private EngineConfig config(int concurrency) {
        return EngineConfig.builder()
                .queue("behavior-q")
                .spawnMode(SpawnMode.LAZY)
                .concurrency(concurrency)
                .claimTimeout(Duration.ofMillis(100))
                .joinPollInterval(Duration.ofMillis(10))
                .build();
    }

    private TaskType<String, String> echo() {
        return TaskType.of("demo.echo", String.class, String.class, (in, ctx) -> in);
    }

    @Test
    void emptyForkJoinsImmediately() {
        engine = LocalTaskEngines.local(config(1), HandlerRegistry.of(echo()));
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("empty"));
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(5));
        assertEquals(JoinState.COMPLETED, joined.state());
        assertEquals(0, joined.results().size());
    }

    @Test
    void submitAfterSealThrows() {
        engine = LocalTaskEngines.local(config(1), HandlerRegistry.of(echo()));
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("sealed"));
        fork.submit(echo(), "x");
        fork.seal();
        assertThrows(ForkClosedException.class, () -> fork.submit(echo(), "y"));
        fork.join(Duration.ofSeconds(5)).requireAllSucceeded();
    }

    @Test
    void unknownTypeSubmitRejected() {
        engine = LocalTaskEngines.local(config(1), HandlerRegistry.of(echo()));
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("unknown"));
        var other = TaskType.of("demo.other", String.class, String.class, (in, ctx) -> in);
        assertThrows(IllegalArgumentException.class, () -> fork.submit(other, "x"));
    }

    @Test
    void maxTasksFullRejectsSubmit() {
        engine = LocalTaskEngines.local(config(1), HandlerRegistry.of(echo()));
        engine.start();
        var fork = engine.fork(ForkOptions.builder().name("tiny").maxTasks(1).build());
        fork.submit(echo(), "one");
        assertThrows(IllegalStateException.class, () -> fork.submit(echo(), "two"));
        fork.seal();
        fork.join(Duration.ofSeconds(5)).requireAllSucceeded();
    }

    @Test
    void noneResultModeStoresNoResults() {
        engine = LocalTaskEngines.local(config(1), HandlerRegistry.of(echo()));
        engine.start();
        var fork = engine.fork(ForkOptions.builder().name("none").resultMode(ResultMode.NONE).build());
        fork.submit(echo(), "x");
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(5));
        assertEquals(JoinState.COMPLETED, joined.state());
        assertEquals(0, joined.results().size());
    }

    @Test
    void highPriorityClaimedBeforeLow() throws Exception {
        List<String> order = new CopyOnWriteArrayList<>();
        var recorder = TaskType.of("demo.order", String.class, String.class, (in, ctx) -> {
            order.add(in);
            return in;
        });
        engine = LocalTaskEngines.local(config(1), HandlerRegistry.of(recorder));
        engine.start();
        engine.pause();
        var fork = engine.fork(ForkOptions.defaults("prio"));
        fork.submit(recorder, "low", TaskOptions.builder().priority(Priority.LOW).build());
        fork.submit(recorder, "high", TaskOptions.builder().priority(Priority.HIGH).build());
        engine.resume();
        fork.seal();
        fork.join(Duration.ofSeconds(5)).requireAllSucceeded();
        assertEquals(List.of("high", "low"), order);
    }

    @Test
    void failFastReturnsWhileSlowTaskStillRunning() throws Exception {
        CountDownLatch releaseSlow = new CountDownLatch(1);
        // single-type engine: behaviour switches on input
        var mixed = TaskType.of("demo.mixed", String.class, String.class, (in, ctx) -> {
            if ("bad".equals(in)) throw new FatalTaskException("boom");
            releaseSlow.await(10, TimeUnit.SECONDS);
            return in;
        });
        engine = LocalTaskEngines.local(config(2), HandlerRegistry.of(mixed));
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("ff"));
        fork.submit(mixed, "slow");
        fork.submit(mixed, "bad");
        fork.seal();
        try {
            var joined = fork.join(Duration.ofSeconds(10)); // default FAIL_FAST
            assertEquals(JoinState.COMPLETED_WITH_FAILURES, joined.state());
            assertEquals(1, joined.failures().size());
            assertTrue(joined.pending() >= 1, "pending=" + joined.pending());
        } finally {
            releaseSlow.countDown();
        }
        var done = fork.join(Duration.ofSeconds(10),
                new JoinOptions(JoinOptions.FailureMode.WAIT_ALL, true, false, false));
        assertEquals(1, done.results().size(), "slow task eventually completes");
    }

    @Test
    void waitAllCollectsBothFailures() {
        var bad = TaskType.of("demo.bad", String.class, String.class, (in, ctx) -> {
            throw new FatalTaskException("boom");
        });
        engine = LocalTaskEngines.local(config(2), HandlerRegistry.of(bad));
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("wa"));
        fork.submit(bad, "1");
        fork.submit(bad, "2");
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(10),
                new JoinOptions(JoinOptions.FailureMode.WAIT_ALL, true, false, false));
        assertEquals(2, joined.failures().size());
    }

    @Test
    void deadlinePassedBeforeStartFailsWithoutRunningHandler() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        var typed = TaskType.of("demo.timed", String.class, String.class, (in, ctx) -> {
            calls.incrementAndGet();
            return in;
        }).withRetry(RetryPolicy.none());
        engine = LocalTaskEngines.local(config(1), HandlerRegistry.of(typed));
        engine.start();
        engine.pause();
        var fork = engine.fork(ForkOptions.defaults("dl"));
        var opts = TaskOptions.builder().deadline(Instant.now().plusMillis(30)).build();
        fork.submit(typed, "x", opts);
        Thread.sleep(80);
        engine.resume();
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(10));
        assertEquals(0, calls.get());
        assertEquals(1, joined.failures().size());
    }

    @Test
    void retentionExpiryReturnsExpired() throws Exception {
        engine = LocalTaskEngines.local(config(1), HandlerRegistry.of(echo()));
        engine.start();
        var fork = engine.fork(ForkOptions.builder().name("exp").retention(Duration.ofMillis(80)).build());
        fork.submit(echo(), "x");
        fork.seal();
        fork.join(Duration.ofSeconds(5)).requireAllSucceeded();
        Thread.sleep(200);
        var again = fork.join(Duration.ofSeconds(2));
        assertEquals(JoinState.EXPIRED, again.state());
    }

    @Test
    void fingerprintMismatchFailsSecondEngineStart() {
        var ops = new LocalTaskBackendOps("behavior-q", Duration.ofSeconds(5));
        var typeA = TaskType.of("demo.a", String.class, String.class, (in, ctx) -> in);
        var typeB = TaskType.of("demo.b", String.class, String.class, (in, ctx) -> in);
        EngineConfig writerCfg = EngineConfig.builder().queue("behavior-q")
                .spawnMode(SpawnMode.LAZY).concurrency(1).fingerprintWriter(true)
                .claimTimeout(Duration.ofMillis(50)).build();
        EngineConfig readerCfg = EngineConfig.builder().queue("behavior-q")
                .spawnMode(SpawnMode.LAZY).concurrency(1)
                .claimTimeout(Duration.ofMillis(50)).build();
        var backend1 = new StandardEngineBackendFactory().of(ops, new LocalWorkerBackendOps());
        TaskEngine first = TaskEngines.of(backend1, writerCfg, HandlerRegistry.of(typeA), new LocalCodec());
        first.start();
        try {
            var backend2 = new StandardEngineBackendFactory().of(ops, new LocalWorkerBackendOps());
            TaskEngine second = TaskEngines.of(backend2, readerCfg, HandlerRegistry.of(typeB), new LocalCodec());
            assertThrows(IllegalStateException.class, second::start);
        } finally {
            first.close();
        }
    }

    @Test
    void failedStartCanBeRetried() {
        // First fingerprint read mismatches (transient/wrong meta); the engine
        // must not cache "started" — a retry after the meta is corrected must
        // really start (supervisor/renewer/relay) and serve work.
        var ops = new LocalTaskBackendOps("retry-q", Duration.ofSeconds(5));
        var type = TaskType.of("demo.retry", String.class, String.class, (in, ctx) -> in);
        // Pre-seed stale meta (schema v0); this engine is not a fingerprint
        // writer, so its first start must fail with a mismatch.
        ops.storeQueueFingerprint("v0:stale", false);
        EngineConfig cfg = EngineConfig.builder().queue("retry-q")
                .spawnMode(SpawnMode.LAZY).concurrency(1)
                .claimTimeout(Duration.ofMillis(50)).joinPollInterval(Duration.ofMillis(10)).build();
        var backend = new StandardEngineBackendFactory().of(ops, new LocalWorkerBackendOps());
        var registry = HandlerRegistry.of(type);
        TaskEngine engine = TaskEngines.of(backend, cfg, registry, new LocalCodec());
        try {
            assertThrows(IllegalStateException.class, engine::start);
            // Correct the meta out-of-band, then retry on the same instance.
            ops.storeQueueFingerprint(registry.fingerprint("local-direct", 1), true);
            engine.start(); // retry must actually start, not silently no-op
            var fork = engine.fork(ForkOptions.defaults("retry"));
            fork.submit(type, "ok");
            fork.seal();
            assertEquals(List.of("ok"), fork.join(Duration.ofSeconds(10)).requireAllSucceeded()
                    .results().stream().map(r -> r.value()).toList());
        } finally {
            engine.close();
        }
    }

    @Test
    void defaultEngineRejectsMultipleTypes() {
        var a = TaskType.of("demo.a", String.class, String.class, (in, ctx) -> in);
        var b = TaskType.of("demo.b", String.class, String.class, (in, ctx) -> in);
        assertThrows(IllegalArgumentException.class,
                () -> LocalTaskEngines.local(config(1), HandlerRegistry.of(a, b)));
        assertThrows(IllegalArgumentException.class,
                () -> LocalTaskEngines.local(config(1), HandlerRegistry.of()));
    }
}
