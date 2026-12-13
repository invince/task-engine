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
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.RetryPolicy;
import io.github.invince.taskengine.model.SpawnMode;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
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

    protected EngineConfig baseConfig(String queue, int concurrency) {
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

    private final List<TaskEngine> created = new ArrayList<>();

    protected TaskEngine tracked(String queue, HandlerRegistry registry, int concurrency) {
        var engine = newEngine(queue, registry, concurrency);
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
}
