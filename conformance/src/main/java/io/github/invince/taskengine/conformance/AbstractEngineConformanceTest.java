package io.github.invince.taskengine.conformance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.FatalTaskException;
import io.github.invince.taskengine.api.ForkClosedException;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.Priority;
import io.github.invince.taskengine.api.RetryableTaskException;
import io.github.invince.taskengine.api.TaskOptions;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.model.JoinState;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.RetryPolicy;
import io.github.invince.taskengine.model.SpawnMode;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Backend conformance suite (TCK): every task backend must pass the same
 * behavioural contract. Subclasses supply engine construction only;
 * engines are created unstarted — each test starts what it needs.
 */
public abstract class AbstractEngineConformanceTest {

    protected abstract String backendName();

    protected abstract TaskEngine newEngine(String queue, HandlerRegistry registry, int concurrency);

    /** Per-test visibility override (JUnit creates a fresh instance per test). */
    protected Duration testVisibilityTimeout;


    protected Duration visibilityTimeout() {
        return testVisibilityTimeout != null ? testVisibilityTimeout : Duration.ofSeconds(5);
    }

    protected EngineConfig baseConfig(String queue, int concurrency) {
        return EngineConfig.builder()
                .queue(queue)
                .role(Role.FULL)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(concurrency)
                .claimTimeout(Duration.ofMillis(100))
                .visibilityTimeout(visibilityTimeout())
                .joinPollInterval(Duration.ofMillis(10))
                .build();
    }

    private final List<TaskEngine> created = new ArrayList<>();

    protected TaskEngine tracked(String queue, HandlerRegistry registry, int concurrency) {
        var engine = newEngine(queue, registry, concurrency);
        created.add(engine);
        return engine;
    }

    /** Track an externally built engine (local-only tests with custom config). */
    protected TaskEngine trackedEngine(TaskEngine engine) {
        created.add(engine);
        return engine;
    }

    protected String queue(String label) {
        return "tck-" + backendName() + "-" + label + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    @AfterEach
    final void closeEngines() {
        for (TaskEngine engine : created) {
            try { engine.close(); } catch (RuntimeException ignored) {}
        }
        created.clear();
    }

    @Test
    void submitJoinReturnsResultsInSubmitOrder() {
        var dbl = TaskType.of("tck.double", Integer.class, Integer.class, (n, ctx) -> n * 2);
        var engine = tracked(queue("join"), HandlerRegistry.of(dbl), 4);
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("tck-join"));
        for (int i = 1; i <= 5; i++) fork.submit(dbl, i);
        fork.seal();
        var results = fork.join(Duration.ofSeconds(15)).requireAllSucceeded().results();
        assertEquals(List.of(2, 4, 6, 8, 10), results.stream().map(r -> r.value()).toList());
    }

    @Test
    void retryThenSuccess() {
        AtomicInteger attempts = new AtomicInteger();
        var flaky = TaskType.of("tck.flaky", String.class, String.class, (in, ctx) -> {
            if (attempts.incrementAndGet() == 1) throw new RetryableTaskException("again");
            return "ok:" + in;
        }).withRetry(RetryPolicy.exponential(3, Duration.ofMillis(10)));
        var engine = tracked(queue("retry"), HandlerRegistry.of(flaky), 2);
        engine.start();
        assertEquals("ok:x", engine.call(flaky, "x", Duration.ofSeconds(15)));
        assertEquals(2, attempts.get());
    }

    @Test
    void fatalFailureIsDeadLetteredAndReadable() {
        var bad = TaskType.of("tck.bad", String.class, String.class,
                (in, ctx) -> { throw new FatalTaskException("boom-tck"); });
        var engine = tracked(queue("dlq"), HandlerRegistry.of(bad), 2);
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("tck-dlq"));
        fork.submit(bad, "payload-1");
        fork.seal();
        assertEquals(1, fork.join(Duration.ofSeconds(15)).failures().size());

        var letters = engine.listDeadLetters(10);
        assertEquals(1, letters.size());
        assertEquals("tck.bad", letters.get(0).envelope().typeId());
        assertEquals("payload-1", letters.get(0).envelope().payload());
        assertEquals("boom-tck", letters.get(0).error().message());
        assertNotNull(letters.get(0).deadAt());
    }

    @Test
    void cancelBeforeStartNeverExecutes() throws Exception {
        AtomicInteger executions = new AtomicInteger();
        var count = TaskType.of("tck.count", String.class, String.class,
                (in, ctx) -> { executions.incrementAndGet(); return in; });
        var engine = tracked(queue("cancel"), HandlerRegistry.of(count), 2);
        engine.start();
        engine.pause();
        var fork = engine.fork(ForkOptions.defaults("tck-cancel"));
        fork.submit(count, "x");
        fork.seal();
        fork.cancel();
        assertEquals(0, executions.get());
    }

    @Test
    void sealRejectsLateSubmit() {
        var echo = TaskType.of("tck.echo", String.class, String.class, (in, ctx) -> in);
        var engine = tracked(queue("seal"), HandlerRegistry.of(echo), 2);
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("tck-seal"));
        fork.submit(echo, "a");
        fork.seal();
        assertThrows(ForkClosedException.class, () -> fork.submit(echo, "late"));
        fork.join(Duration.ofSeconds(10));
    }

    @Test
    void unknownTypeRejectedAtSubmit() {
        var echo = TaskType.of("tck.echo", String.class, String.class, (in, ctx) -> in);
        var unknown = TaskType.of("tck.unknown", String.class, String.class, (in, ctx) -> in);
        var engine = tracked(queue("unknown"), HandlerRegistry.of(echo), 2);
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("tck-unknown"));
        assertThrows(RuntimeException.class, () -> fork.submit(unknown, "x"));
    }

    @Test
    void maxTasksRejectsOverflow() {
        AtomicInteger executions = new AtomicInteger();
        var count = TaskType.of("tck.count", String.class, String.class,
                (in, ctx) -> { executions.incrementAndGet(); return in; });
        var engine = tracked(queue("max"), HandlerRegistry.of(count), 2);
        engine.start();
        var fork = engine.fork(ForkOptions.builder().name("tck-max").maxTasks(1).build());
        fork.submit(count, "one");
        assertThrows(IllegalStateException.class, () -> fork.submit(count, "two"));
        fork.seal();
        fork.join(Duration.ofSeconds(10)).requireAllSucceeded();
        assertEquals(1, executions.get());
    }

    @Test
    void priorityClaimOrderHighBeforeLow() {
        List<String> order = new CopyOnWriteArrayList<>();
        var recorder = TaskType.of("tck.recorder", String.class, String.class,
                (in, ctx) -> { order.add(in); return in; });
        var engine = tracked(queue("prio"), HandlerRegistry.of(recorder), 1);
        engine.start();
        engine.pause();
        var fork = engine.fork(ForkOptions.defaults("tck-prio"));
        fork.submit(recorder, "low", TaskOptions.builder().priority(Priority.LOW).build());
        fork.submit(recorder, "high", TaskOptions.builder().priority(Priority.HIGH).build());
        fork.seal();
        engine.resume();
        fork.join(Duration.ofSeconds(15)).requireAllSucceeded();
        assertEquals(List.of("high", "low"), order);
    }

    @Test
    void deadlinePassedSkipsExecutionAndFails() {
        AtomicInteger executions = new AtomicInteger();
        var count = TaskType.of("tck.count", String.class, String.class,
                (in, ctx) -> { executions.incrementAndGet(); return in; });
        var engine = tracked(queue("deadline"), HandlerRegistry.of(count), 2);
        engine.start();
        var overdue = TaskOptions.builder().deadline(Instant.now().minusSeconds(1)).build();
        var fork = engine.fork(ForkOptions.defaults("tck-deadline"));
        fork.submit(count, "x", overdue);
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(15));
        assertEquals(1, joined.failures().size());
        assertEquals(0, executions.get());
    }

    @Test
    void idempotentSubmitDedupesExecution() {
        AtomicInteger executions = new AtomicInteger();
        var count = TaskType.of("tck.count", Integer.class, Integer.class,
                (in, ctx) -> { executions.incrementAndGet(); return in * 2; });
        var engine = tracked(queue("idem"), HandlerRegistry.of(count), 2);
        engine.start();
        var opts = TaskOptions.builder().idempotencyKey("same-key").build();
        var fork = engine.fork(ForkOptions.defaults("tck-idem"));
        var first = fork.submit(count, 21, opts);
        var second = fork.submit(count, 21, opts);
        assertEquals(first.taskId(), second.taskId());
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(15)).requireAllSucceeded();
        assertEquals(1, executions.get());
        assertEquals(1, joined.results().size());
    }

    @Test
    void callReturnsSingleResult() {
        var dbl = TaskType.of("tck.double", Integer.class, Integer.class, (n, ctx) -> n * 2);
        var engine = tracked(queue("call"), HandlerRegistry.of(dbl), 2);
        engine.start();
        assertEquals(84, engine.call(dbl, 42, Duration.ofSeconds(15)));
    }

    @Test
    void outboxDeliveredToBoundEngine() throws Exception {
        List<String> notes = new CopyOnWriteArrayList<>();
        List<Map<String, String>> noteTags = new CopyOnWriteArrayList<>();
        var notify = TaskType.of("tck.notify", String.class, String.class, (in, ctx) -> {
            notes.add(in);
            noteTags.add(Map.copyOf(ctx.tags()));
            return "noted";
        });
        var order = TaskType.of("tck.order", String.class, String.class, (in, ctx) -> {
            ctx.outbox().enqueue(notify, "order-done:" + in);
            return "ok";
        });

        var target = tracked(queue("outbox-target"), HandlerRegistry.of(notify), 2);
        var source = tracked(queue("outbox-source"), HandlerRegistry.of(order), 2);
        source.bindOutboxTarget(notify.id(), target);
        target.start();
        source.start();

        var fork = source.fork(ForkOptions.defaults("tck-outbox"));
        var ref = fork.submit(order, "A1");
        fork.seal();
        fork.join(Duration.ofSeconds(15)).requireAllSucceeded();

        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (notes.isEmpty() && System.nanoTime() < deadline) Thread.sleep(10);
        if (notes.isEmpty()) fail("outbox notification was not delivered");
        assertEquals(List.of("order-done:A1"), notes);
        assertEquals(ref.taskId().value(), noteTags.get(0).get("outbox.sourceTaskId"));
        assertTrue(noteTags.get(0).get("outbox.entryId") != null);
    }

    // ---- #5 seal vs submit race (docs/08 A2): at most one side wins, no lost task ----

    @Test
    void sealRacingSubmitNeverLosesAcceptedTask() throws Exception {
        AtomicInteger executions = new AtomicInteger();
        var echo = TaskType.of("tck.echo", Integer.class, Integer.class,
                (in, ctx) -> { executions.incrementAndGet(); return in; });
        var engine = tracked(queue("sealrace"), HandlerRegistry.of(echo), 4);
        engine.start();
        engine.pause();
        var fork = engine.fork(ForkOptions.defaults("tck-sealrace"));
        int threads = 8, perThread = 25;
        var barrier = new CyclicBarrier(threads + 1);
        Set<Integer> accepted = ConcurrentHashMap.newKeySet();
        AtomicInteger rejected = new AtomicInteger();
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        for (int t = 0; t < threads; t++) {
            int base = t * perThread;
            pool.submit(() -> {
                barrier.await(10, TimeUnit.SECONDS);
                for (int i = 0; i < perThread; i++) {
                    int v = base + i;
                    try {
                        fork.submit(echo, v);
                        accepted.add(v);
                    } catch (ForkClosedException e) {
                        rejected.incrementAndGet();
                    }
                }
                return null;
            });
        }
        barrier.await(10, TimeUnit.SECONDS);
        fork.seal();
        pool.shutdown();
        assertTrue(pool.awaitTermination(30, TimeUnit.SECONDS));
        engine.resume();
        var joined = fork.join(Duration.ofSeconds(30));
        // Every accepted submit executed exactly once; every other attempt was cleanly rejected.
        assertEquals(accepted.size(), executions.get(), "accepted submits must each execute once");
        assertEquals(accepted.size() + rejected.get(), threads * perThread);
        assertEquals(accepted.size(), joined.results().size());
        assertEquals(accepted, Set.copyOf(joined.results().stream().map(r -> r.value()).toList()));
        assertEquals(0, joined.failures().size());
    }

    // ---- #30 concurrent submit/complete version-conflict churn (docs/08 A18) ----

    @Test
    void concurrentSubmitWhileWorkersCompleteNoLostOrDuplicate() throws Exception {
        AtomicInteger executions = new AtomicInteger();
        var dbl = TaskType.of("tck.double", Integer.class, Integer.class,
                (n, ctx) -> { executions.incrementAndGet(); return n * 2; });
        var engine = tracked(queue("churn"), HandlerRegistry.of(dbl), 4);
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("tck-churn"));
        int threads = 4, perThread = 10;
        var barrier = new CyclicBarrier(threads);
        java.util.List<Throwable> submitErrors = new CopyOnWriteArrayList<>();
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        for (int t = 0; t < threads; t++) {
            int base = t * perThread;
            pool.submit(() -> {
                barrier.await(10, TimeUnit.SECONDS);
                for (int i = 0; i < perThread; i++) {
                    try {
                        fork.submit(dbl, base + i);
                    } catch (Throwable e) {
                        submitErrors.add(e);
                    }
                }
                return null;
            });
        }
        pool.shutdown();
        assertTrue(pool.awaitTermination(60, TimeUnit.SECONDS));
        assertEquals(0, submitErrors.size(), "submit must not fail under contention: " + submitErrors);
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(60)).requireAllSucceeded();
        assertEquals(threads * perThread, executions.get(),
                "executions (join state=" + joined.state() + ", results=" + joined.results().size()
                        + ", pending=" + joined.pending() + ")");
        assertEquals(threads * perThread, joined.results().size());
        assertEquals(threads * perThread,
                joined.results().stream().map(r -> r.value()).distinct().count());
    }

    // ---- #12 cancel vs running handler: terminal state first-writer-wins (docs/08 §3) ----

    @Test
    void cancelRacingRunningHandlerDiscardsLateSuccess() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger executions = new AtomicInteger();
        var slow = TaskType.of("tck.slow", String.class, String.class, (in, ctx) -> {
            executions.incrementAndGet();
            started.countDown();
            if (!release.await(30, TimeUnit.SECONDS)) throw new IllegalStateException("test latch timeout");
            return "late:" + in;
        });
        var engine = tracked(queue("cancelrace"), HandlerRegistry.of(slow), 2);
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("tck-cancelrace"));
        var ref = fork.submit(slow, "x");
        fork.seal();
        assertTrue(started.await(15, TimeUnit.SECONDS), "handler must be running before cancel");
        fork.cancel();
        var atCancel = fork.join(Duration.ofSeconds(15));
        assertEquals(JoinState.CANCELLED, atCancel.state());
        assertEquals(0, atCancel.results().size());
        release.countDown();
        // Poll until the late completion is processed and the cancellation booked
        // (the at-cancel snapshot above legitimately still shows the running task).
        var joined = fork.join(Duration.ofSeconds(15));
        long pollDeadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while ((joined.pending() != 0 || !joined.cancelled().contains(ref.taskId()))
                && System.nanoTime() < pollDeadline) {
            Thread.sleep(20);
            joined = fork.join(Duration.ofSeconds(15));
        }
        assertEquals(1, executions.get());
        assertEquals(0, joined.results().size(), "late success after cancel must write no result");
        assertEquals(0, joined.failures().size());
        assertEquals(JoinState.CANCELLED, joined.state());
        assertTrue(joined.cancelled().contains(ref.taskId()),
                "running task must be booked cancelled once its late completion is processed, got " + joined);
        assertEquals(0, joined.pending(), "pending must drop to zero after the cancellation booking");
    }

    // #16/#25 lease-reclaim fencing lives in RedisConformanceTest (two engines):
    // a single in-process engine's renewer keeps the lease alive by design, so
    // reclaim can only happen once the owning node's renewer stops (docs/03 §13).
}
