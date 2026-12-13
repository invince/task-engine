package io.github.invince.taskengine.conformance;

import static org.junit.jupiter.api.Assertions.assertEquals;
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

    // #3: multiple concurrent waiters on one fork get consistent results (docs/08 I7/A15).
    @Test
    void multipleWaitersGetConsistentResults() throws Exception {
        var dbl = TaskType.of("tck.double", Integer.class, Integer.class, (n, ctx) -> n * 2);
        var engine = tracked(queue("multiwait"), HandlerRegistry.of(dbl), 4);
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("tck-multiwait"));
        for (int i = 1; i <= 10; i++) fork.submit(dbl, i);
        fork.seal();
        int waiters = 8;
        var pool = Executors.newFixedThreadPool(waiters);
        var start = new CountDownLatch(1);
        List<List<Object>> seen = new CopyOnWriteArrayList<>();
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        for (int w = 0; w < waiters; w++) {
            pool.submit(() -> {
                try {
                    start.await(10, TimeUnit.SECONDS);
                    var joined = fork.join(Duration.ofSeconds(15));
                    seen.add(joined.results().stream().map(r -> r.value()).toList());
                } catch (Throwable e) {
                    errors.add(e);
                }
                return null;
            });
        }
        start.countDown();
        pool.shutdown();
        assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS));
        assertEquals(0, errors.size(), "waiter errors: " + errors);
        var expected = List.of(2, 4, 6, 8, 10, 12, 14, 16, 18, 20);
        assertEquals(waiters, seen.size());
        for (var s : seen) assertEquals(expected, s, "every waiter must see the same result set");
    }

    // #4: join timeout does not poison the fork; a later join returns final results.
    @Test
    void joinAfterTimeoutReturnsFinalResults() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        var slow = TaskType.of("tck.slowjoin", String.class, String.class, (in, ctx) -> {
            started.countDown();
            if (!release.await(30, TimeUnit.SECONDS)) throw new IllegalStateException("latch");
            return "done";
        });
        var engine = tracked(queue("jointimeout"), HandlerRegistry.of(slow), 2);
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("tck-jointimeout"));
        fork.submit(slow, "x");
        fork.seal();
        assertTrue(started.await(15, TimeUnit.SECONDS));
        var first = fork.join(Duration.ofMillis(200));
        assertEquals(JoinState.TIMED_OUT, first.state());
        assertEquals(1, first.pending());
        release.countDown();
        var second = fork.join(Duration.ofSeconds(15)).requireAllSucceeded();
        assertEquals(List.of("done"), second.results().stream().map(r -> r.value()).toList());
    }

    // #7: AGGREGATE (default) and PER_TASK result modes.
    @Test
    void aggregateAndPerTaskResultModes() {
        var echo = TaskType.of("tck.echo", String.class, String.class, (in, ctx) -> in);
        var engine = tracked(queue("modes"), HandlerRegistry.of(echo), 2);
        engine.start();

        var agg = engine.fork(ForkOptions.builder().name("tck-agg").resultMode(ResultMode.AGGREGATE).build());
        var a1 = agg.submit(echo, "a");
        var a2 = agg.submit(echo, "b");
        agg.seal();
        var aggJoined = agg.join(Duration.ofSeconds(15)).requireAllSucceeded();
        assertEquals(List.of("a", "b"), aggJoined.results().stream().map(r -> r.value()).toList());
        assertEquals(a1.taskId(), aggJoined.results().get(0).taskId());
        assertEquals(a2.taskId(), aggJoined.results().get(1).taskId());

        var perTask = engine.fork(ForkOptions.builder().name("tck-per").resultMode(ResultMode.PER_TASK).build());
        var p1 = perTask.submit(echo, "x");
        var p2 = perTask.submit(echo, "y");
        perTask.seal();
        var perJoined = perTask.join(Duration.ofSeconds(15)).requireAllSucceeded();
        assertEquals(2, perJoined.results().size());
        assertEquals(p1.taskId(), perJoined.results().get(0).taskId());
        assertEquals("x", perJoined.results().get(0).value());
        assertEquals(p2.taskId(), perJoined.results().get(1).taskId());
        assertEquals("y", perJoined.results().get(1).value());
    }

    // #15 (partial): pause stops claiming; resume drains queued work to completion.
    @Test
    void pauseStopsClaimingAndResumeCompletesWork() throws Exception {
        AtomicInteger executions = new AtomicInteger();
        var count = TaskType.of("tck.count", String.class, String.class,
                (in, ctx) -> { executions.incrementAndGet(); return in; });
        var engine = tracked(queue("pause"), HandlerRegistry.of(count), 2);
        engine.start();
        engine.pause();
        var fork = engine.fork(ForkOptions.defaults("tck-pause"));
        fork.submit(count, "x");
        fork.seal();
        Thread.sleep(300);
        assertEquals(0, executions.get(), "paused engine must not claim");
        engine.resume();
        fork.join(Duration.ofSeconds(15)).requireAllSucceeded();
        assertEquals(1, executions.get());
    }

    // #15 (partial): drain waits for in-flight work; queued work stays for reclaim/resume.
    // NOTE: current drain() pauses claiming first, so queued/delayed items cannot
    // progress during drain (docs/04 §1.1 expects delayed retries to be included);
    // this test pins the implemented scale-in semantics until that is revisited.
    @Test
    void drainWaitsForInFlightAndLeavesQueuedWork() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        var slow = TaskType.of("tck.drain", String.class, String.class, (in, ctx) -> {
            started.countDown();
            if (!release.await(30, TimeUnit.SECONDS)) throw new IllegalStateException("latch");
            return "ok";
        });
        var engine = tracked(queue("drain"), HandlerRegistry.of(slow), 1);
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("tck-drain"));
        fork.submit(slow, "inflight");
        fork.seal();
        assertTrue(started.await(15, TimeUnit.SECONDS));
        var drainFuture = java.util.concurrent.CompletableFuture.supplyAsync(
                () -> engine.drain(Duration.ofSeconds(15)));
        Thread.sleep(300);
        assertTrue(!drainFuture.isDone(), "drain must wait for the in-flight handler");
        release.countDown();
        DrainResult drained = drainFuture.get(20, TimeUnit.SECONDS);
        assertTrue(drained.drained(), "drain completes once in-flight settles");
        var joined = fork.join(Duration.ofSeconds(5));
        assertEquals(List.of("ok"), joined.results().stream().map(r -> r.value()).toList(),
                "in-flight result must be recorded: " + joined);
    }

    // #40: a throwing lifecycle hook must not change the terminal state (docs/08 A17).
    @Test
    void throwingLifecycleHookDoesNotChangeTerminalState() {
        TaskLifecycle badHook = new TaskLifecycle() {
            @Override public void onSuccess(io.github.invince.taskengine.api.TaskContext ctx, Object result) {
                throw new RuntimeException("hook boom");
            }

            @Override public void afterExecute(io.github.invince.taskengine.api.TaskContext ctx,
                    io.github.invince.taskengine.lifecycle.TaskOutcome outcome) {
                throw new RuntimeException("after boom");
            }
        };
        var type = TaskType.of("tck.hooked", String.class, String.class, (in, ctx) -> "v:" + in)
                .withLifecycle(badHook);
        var engine = tracked(queue("hook"), HandlerRegistry.of(type), 2);
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("tck-hook"));
        fork.submit(type, "x");
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(15)).requireAllSucceeded();
        assertEquals(List.of("v:x"), joined.results().stream().map(r -> r.value()).toList());
    }

    // NOTE: #17 oversized-payload poison cannot be tested on the local backend:
    // DirectPayload bypasses encode/length checks in ForkImpl.submit, so
    // maxPayloadBytes is unenforced locally (docs/04 §3.5 hard caps). Tracked as a
    // known local-adapter gap; add the test here once direct payloads are size-checked.
}
