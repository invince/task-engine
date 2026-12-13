package io.github.invince.taskengine.task.local;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.EngineManager;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.FatalTaskException;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.RetryableTaskException;
import io.github.invince.taskengine.api.TaskContext;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import io.github.invince.taskengine.model.RetryPolicy;
import io.github.invince.taskengine.model.SpawnMode;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Two-engine topology: the order engine (one type) persists outbox entries
 * targeting the notify engine (one type); the order engine's relay resolves
 * the target via EngineManager and submits there.
 */
class OutboxTest {
    static final String ORDER_Q = "outbox-order-q";
    static final String NOTIFY_Q = "outbox-notify-q";

    private EngineManager manager;

    private final List<String> notifications = new CopyOnWriteArrayList<>();
    private final List<Map<String, String>> notificationTags = new CopyOnWriteArrayList<>();

    private final TaskType<String, String> notify = TaskType.of("ob.notify", String.class, String.class,
            (in, ctx) -> {
                notifications.add(in);
                notificationTags.add(Map.copyOf(ctx.tags()));
                return "noted";
            });

    @AfterEach void tearDown() { if (manager != null) manager.close(); }

    private EngineConfig config(String queue) {
        return EngineConfig.builder()
                .queue(queue)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(2)
                .outboxPollInterval(Duration.ofMillis(20))
                .claimTimeout(Duration.ofMillis(100))
                .joinPollInterval(Duration.ofMillis(10))
                .build();
    }

    private TaskEngine newTopology(TaskType<String, String> orderType) {
        var orderEngine = LocalTaskEngines.local(config(ORDER_Q), HandlerRegistry.of(orderType));
        var notifyEngine = LocalTaskEngines.local(config(NOTIFY_Q), HandlerRegistry.of(notify));
        orderEngine.bindOutboxTarget(notify.id(), notifyEngine);
        manager = EngineManager.builder()
                .engine(ORDER_Q, orderEngine)
                .engine(NOTIFY_Q, notifyEngine)
                .build();
        manager.startAll();
        return orderEngine;
    }

    private void awaitTrue(String what, BooleanSupplier cond) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline) {
            if (cond.getAsBoolean()) return;
            Thread.sleep(10);
        }
        throw new AssertionError("condition not met within 5s: " + what);
    }

    @Test
    void handlerEnqueueIsDeliveredToNotifyEngine() throws Exception {
        var order = TaskType.of("ob.order", String.class, String.class, (in, ctx) -> {
            ctx.outbox().enqueue(notify, "order-done:" + in);
            return "ok";
        });
        var e = newTopology(order);
        var fork = e.fork(ForkOptions.defaults("ob-1"));
        var ref = fork.submit(order, "A1");
        fork.seal();
        fork.join(Duration.ofSeconds(10)).requireAllSucceeded();

        awaitTrue("notification delivered", () -> notifications.size() == 1);
        assertEquals(List.of("order-done:A1"), notifications);
        assertEquals(ref.taskId().value(), notificationTags.get(0).get("outbox.sourceTaskId"));
        assertTrue(notificationTags.get(0).get("outbox.entryId") != null);
    }

    @Test
    void successHookEnqueueIsDelivered() throws Exception {
        var hook = new TaskLifecycle() {
            @Override public void onSuccess(TaskContext ctx, Object result) {
                ctx.outbox().enqueue(notify, "hook-success:" + ctx.taskId().value());
            }
        };
        var order = TaskType.of("ob.order", String.class, String.class, (in, ctx) -> "ok").withLifecycle(hook);
        var e = newTopology(order);
        var fork = e.fork(ForkOptions.defaults("ob-2"));
        fork.submit(order, "B1");
        fork.seal();
        fork.join(Duration.ofSeconds(10)).requireAllSucceeded();
        awaitTrue("hook notification delivered", () -> notifications.size() == 1);
        assertTrue(notifications.get(0).startsWith("hook-success:"));
    }

    @Test
    void failureHookEnqueueIsDeliveredOnDeadLetter() throws Exception {
        var hook = new TaskLifecycle() {
            @Override public void onFailure(TaskContext ctx, Throwable error) {
                ctx.outbox().enqueue(notify, "hook-failure:" + ctx.typeId());
            }
        };
        var order = TaskType.of("ob.order", String.class, String.class, (in, ctx) -> {
            throw new FatalTaskException("boom");
        }).withLifecycle(hook);
        var e = newTopology(order);
        var fork = e.fork(ForkOptions.defaults("ob-3"));
        fork.submit(order, "C1");
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(10));
        assertEquals(1, joined.failures().size());
        awaitTrue("failure notification delivered", () -> notifications.size() == 1);
        assertEquals(List.of("hook-failure:ob.order"), notifications);
    }

    @Test
    void retryAttemptOutboxIsDiscardedExactlyOnceAtTerminal() throws Exception {
        AtomicInteger attempts = new AtomicInteger();
        var order = TaskType.of("ob.order", String.class, String.class, (in, ctx) -> {
            ctx.outbox().enqueue(notify, "attempt-" + ctx.attempt());
            if (attempts.incrementAndGet() == 1) throw new RetryableTaskException("again");
            return "ok";
        }).withRetry(RetryPolicy.exponential(3, Duration.ofMillis(10)));
        var e = newTopology(order);
        var fork = e.fork(ForkOptions.defaults("ob-4"));
        fork.submit(order, "D1");
        fork.seal();
        fork.join(Duration.ofSeconds(10)).requireAllSucceeded();

        awaitTrue("terminal notification delivered", () -> notifications.size() == 1);
        Thread.sleep(300);
        assertEquals(List.of("attempt-2"), notifications, "only the terminal attempt's entry may land");
    }

    @Test
    void dedicatedOutboxHookIsDelivered() throws Exception {
        var hook = new TaskLifecycle() {
            @Override public void onOutboxSuccess(TaskContext ctx, Object result) {
                ctx.outbox().enqueue(notify, "dedicated-hook:" + result);
            }
        };
        var order = TaskType.of("ob.order", String.class, String.class, (in, ctx) -> "ok").withLifecycle(hook);
        var e = newTopology(order);
        var fork = e.fork(ForkOptions.defaults("ob-5"));
        fork.submit(order, "E1");
        fork.seal();
        fork.join(Duration.ofSeconds(10)).requireAllSucceeded();
        awaitTrue("dedicated hook notification delivered", () -> notifications.size() == 1);
        assertEquals(List.of("dedicated-hook:ok"), notifications);
    }
}
