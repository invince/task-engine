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
import java.util.concurrent.CountDownLatch;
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
        return newTopology(orderType, notify);
    }

    private TaskEngine newTopology(TaskType<String, String> orderType,
                                   TaskType<String, String> targetType) {
        var orderEngine = LocalTaskEngines.local(config(ORDER_Q), HandlerRegistry.of(orderType));
        var notifyEngine = LocalTaskEngines.local(config(NOTIFY_Q), HandlerRegistry.of(targetType));
        orderEngine.bindOutboxTarget(targetType.id(), notifyEngine);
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

    // docs/09 §5.1/§5.3: compensation-as-task dispatched atomically with onFail
    // (via onOutboxFailure), executed idempotently against a business ledger.
    @Test
    void compensationDispatchedOnFinalFailureExactlyOnce() throws Exception {
        java.util.Set<String> released = java.util.concurrent.ConcurrentHashMap.newKeySet();
        AtomicInteger releaseCount = new AtomicInteger();
        var compensate = TaskType.of("ob.compensate", String.class, String.class, (in, ctx) -> {
            // Idempotent handler (§5.3): check business state first.
            if (released.add(in)) releaseCount.incrementAndGet();
            return "released";
        });
        TaskLifecycle compHook = new TaskLifecycle() {
            @Override public void onOutboxFailure(TaskContext ctx, Throwable error) {
                ctx.outbox().enqueue(compensate, ctx.taskId().value());
            }
        };
        var charge = TaskType.of("ob.charge", String.class, String.class,
                (in, ctx) -> { throw new FatalTaskException("card declined"); })
                .withLifecycle(compHook);
        var e = newTopology(charge, compensate);
        var fork = e.fork(ForkOptions.defaults("comp-1"));
        var ref = fork.submit(charge, "order-1");
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(10));
        assertEquals(1, joined.failures().size());
        awaitTrue("compensation executed",
                () -> released.equals(java.util.Set.of(ref.taskId().value())));
        Thread.sleep(300);
        assertEquals(1, releaseCount.get(), "compensation business effect must happen exactly once");
    }

    // §5.3: duplicate delivery (at-least-once) must not double-apply the effect:
    // handler checks the ledger first and returns without re-releasing.
    @Test
    void compensationIdempotentUnderDuplicateDelivery() throws Exception {
        java.util.Set<String> released = java.util.concurrent.ConcurrentHashMap.newKeySet();
        AtomicInteger executions = new AtomicInteger();
        AtomicInteger releaseCount = new AtomicInteger();
        var compensate = TaskType.of("ob.compensate", String.class, String.class, (in, ctx) -> {
            executions.incrementAndGet();
            if (released.add(in)) releaseCount.incrementAndGet();
            return "released";
        });
        var compEngine = LocalTaskEngines.local(config(NOTIFY_Q), HandlerRegistry.of(compensate));
        manager = EngineManager.builder().engine(NOTIFY_Q, compEngine).build();
        manager.startAll();
        // Two separate dispatch attempts for the same original task (at-least-once redelivery).
        for (int i = 0; i < 2; i++) {
            var fork = compEngine.fork(ForkOptions.defaults("comp-dup-" + i));
            fork.submit(compensate, "order-9",
                    io.github.invince.taskengine.api.TaskOptions.builder()
                            .idempotencyKey("orig-task-9").build());
            fork.seal();
            fork.join(Duration.ofSeconds(10)).requireAllSucceeded();
        }
        assertEquals(2, executions.get(), "both deliveries execute the handler (at-least-once)");
        assertEquals(1, releaseCount.get(), "business effect applied once only");
    }

    // §5.1: the compensation task itself failing goes to DLQ and does not recurse.
    @Test
    void compensationFailureDeadLettersWithoutRecursion() throws Exception {
        AtomicInteger compExecutions = new AtomicInteger();
        var compensate = TaskType.of("ob.compensate", String.class, String.class, (in, ctx) -> {
            compExecutions.incrementAndGet();
            throw new FatalTaskException("release failed");
        });
        TaskLifecycle compHook = new TaskLifecycle() {
            @Override public void onOutboxFailure(TaskContext ctx, Throwable error) {
                ctx.outbox().enqueue(compensate, ctx.taskId().value());
            }
        };
        var charge = TaskType.of("ob.charge", String.class, String.class,
                (in, ctx) -> { throw new FatalTaskException("card declined"); })
                .withLifecycle(compHook);
        var chargeEngine = newTopology(charge, compensate);
        var fork = chargeEngine.fork(ForkOptions.defaults("comp-3"));
        fork.submit(charge, "order-3");
        fork.seal();
        fork.join(Duration.ofSeconds(10));
        awaitTrue("compensation attempted", () -> compExecutions.get() >= 1);
        awaitTrue("compensation dead-lettered",
                () -> !compEngineOf().listDeadLetters(10).isEmpty());
        Thread.sleep(500);
        assertEquals(1, compExecutions.get(), "fatal compensation must not retry or recurse");
        assertEquals("ob.compensate", compEngineOf().listDeadLetters(10).get(0).envelope().typeId());
    }

    private TaskEngine compEngineOf() {
        return manager.engine(NOTIFY_Q);
    }

    // docs/09 §6 (L7): handler observes cancellation, rolls back its business
    // effect exactly once (guarded by the business ledger), then cooperates.
    @Test
    void cancellationTriggersIdempotentRollback() throws Exception {
        java.util.Set<String> rolledBack = java.util.concurrent.ConcurrentHashMap.newKeySet();
        AtomicInteger rollbackCount = new AtomicInteger();
        CountDownLatch entered = new CountDownLatch(1);
        var charge = TaskType.of("ob.charge", String.class, String.class, (in, ctx) -> {
            entered.countDown();
            while (!ctx.cancellation().isCancelled()) {
                try {
                    Thread.sleep(10);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            // Rollback on cancellation: idempotent via business ledger guard.
            if (rolledBack.add(in)) rollbackCount.incrementAndGet();
            throw new io.github.invince.taskengine.api.TaskCancelledException("cancelled");
        });
        var e = newTopology(charge);
        var fork = e.fork(ForkOptions.defaults("comp-cancel"));
        fork.submit(charge, "order-7");
        fork.seal();
        assertTrue(entered.await(10, java.util.concurrent.TimeUnit.SECONDS));
        fork.cancel();
        var joined = fork.join(Duration.ofSeconds(10));
        assertEquals(io.github.invince.taskengine.model.JoinState.CANCELLED, joined.state());
        assertEquals(0, joined.results().size());
        // join returns as soon as the fork is CANCELLED; the running handler
        // observes the cancellation token asynchronously and rolls back.
        awaitTrue("handler observed cancellation and rolled back", () -> rollbackCount.get() == 1);
        assertEquals(1, rollbackCount.get(), "rollback must run exactly once");
        assertEquals(java.util.Set.of("order-7"), rolledBack);
    }

    // docs/09 §7 (L8): parent catches child-batch failure and dispatches
    // whole-order compensation with a deterministic key (parent taskId).
    // Parent is at-least-once: it dispatches on every attempt, but the
    // compensation effect must land exactly once (handler-side ledger guard).
    @Test
    void parentBatchFailureDispatchesIdempotentCompensation() throws Exception {
        java.util.Set<String> compensated = java.util.concurrent.ConcurrentHashMap.newKeySet();
        AtomicInteger compEffect = new AtomicInteger();
        AtomicInteger compExecutions = new AtomicInteger();
        var compensate = TaskType.of("ob.compensate", String.class, String.class, (in, ctx) -> {
            compExecutions.incrementAndGet();
            if (compensated.add(in)) compEffect.incrementAndGet();
            return "compensated";
        });
        TaskEngine[] compRef = new TaskEngine[1];
        @SuppressWarnings("unchecked")
        TaskType<String, String>[] parentRef = new TaskType[1];
        TaskType<String, String> parent = TaskType.of("ob.parent", String.class, String.class, (in, ctx) -> {
            if (in.equals("child:fail")) throw new FatalTaskException("child failed");
            if (in.equals("child:ok")) return "child-ok";
            var children = ctx.forkDetached(ForkOptions.defaults("children"));
            children.submit(parentRef[0], "child:ok");
            children.submit(parentRef[0], "child:fail");
            children.seal();
            var childJoin = children.join(Duration.ofSeconds(10));
            if (!childJoin.failures().isEmpty()) {
                var compFork = compRef[0].fork(ForkOptions.defaults("batch-comp"));
                compFork.submit(compensate, ctx.taskId().value(),
                        io.github.invince.taskengine.api.TaskOptions.builder()
                                .idempotencyKey(ctx.taskId().value()).build());
                compFork.seal();
                compFork.join(Duration.ofSeconds(10)).requireAllSucceeded();
                throw new RetryableTaskException("batch failed, compensated");
            }
            return "batch-ok";
        });
        parentRef[0] = parent;
        var parentEngine = newTopology(parent, compensate);
        compRef[0] = compEngineOf();
        var fork = parentEngine.fork(ForkOptions.defaults("batch-1"));
        fork.submit(parent, "parent");
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(30));
        assertEquals(1, joined.failures().size(),
                "parent exhausts retries because one child always fails: " + joined);
        assertTrue(compExecutions.get() >= 2,
                "compensation dispatched on multiple parent attempts, got " + compExecutions.get());
        assertEquals(1, compEffect.get(), "whole-order compensation effect must land exactly once");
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
