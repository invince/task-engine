package io.github.invince.taskengine.demo;

import io.github.invince.taskengine.EngineManager;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.Fork;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.JoinResult;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.task.local.LocalTaskEngines;
import java.io.PrintStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Minimal demo of the same-engine transactional outbox (local stack).
 *
 * <p>Two orders are submitted to the order engine (single type). The order
 * handler enqueues a notification targeting the notify engine via
 * {@code ctx.outbox().enqueue(NOTIFY, ...)} on the order engine, which is bound
 * to the notify engine as its outbox target. The entry is persisted atomically
 * with the order task's terminal state, and the order engine's relay delivers
 * it to the bound notify engine as a notification task.
 *
 * <p>Expected output:
 * <pre>
 * orders processed=[processed:A1, processed:B1]
 * notifications received=[order-completed:A1, order-completed:B1]
 * OUTBOX DEMO OK
 * </pre>
 */
public final class OutboxDemoApp {

    public static void main(String[] args) {
        if (runDemo(System.out) != 2) System.exit(1);
    }

    /** Runs the demo and returns how many notifications were delivered (2 for the fixed input). */
    static int runDemo(PrintStream out) {
        List<String> received = new CopyOnWriteArrayList<>();

        TaskType<String, String> notify = TaskType.of("demo.outbox.notify", String.class, String.class,
                (payload, ctx) -> {
                    received.add(payload);
                    return "noted";
                });
        TaskType<String, String> order = TaskType.of("demo.outbox.order", String.class, String.class,
                (payload, ctx) -> {
                    // Business event happens here; record the notification as data.
                    // It is merged into this task's terminal plan and relay-delivered later.
                    ctx.outbox().enqueue(notify, "order-completed:" + payload);
                    return "processed:" + payload;
                });

        EngineConfig orderConfig = EngineConfig.builder()
                .queue("demo-outbox-order")
                .role(Role.FULL)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(2)
                .outboxPollInterval(Duration.ofMillis(20))
                .claimTimeout(Duration.ofMillis(100))
                .joinPollInterval(Duration.ofMillis(10))
                .build();
        EngineConfig notifyConfig = EngineConfig.builder()
                .queue("demo-outbox-notify")
                .role(Role.FULL)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(2)
                .claimTimeout(Duration.ofMillis(100))
                .joinPollInterval(Duration.ofMillis(10))
                .build();

        List<String> orders = List.of("A1", "B1");
        // One engine per type: the order engine persists outbox entries, its relay
        // resolves the notify engine via the manager and submits there.
        var orderEngine = LocalTaskEngines.local(orderConfig, HandlerRegistry.of(order));
        var notifyEngine = LocalTaskEngines.local(notifyConfig, HandlerRegistry.of(notify));
        orderEngine.bindOutboxTarget(notify.id(), notifyEngine);
        try (EngineManager manager = EngineManager.builder()
                .engine("demo-outbox-order", orderEngine)
                .engine("demo-outbox-notify", notifyEngine)
                .build()) {
            manager.startAll();
            TaskEngine engine = manager.engine("demo-outbox-order");
            Fork<String> fork = engine.fork(ForkOptions.defaults("demo-outbox-batch"));
            for (String id : orders) fork.submit(order, id);
            fork.seal();

            JoinResult<String> joined = fork.join(Duration.ofSeconds(10)).requireAllSucceeded();
            List<String> processed = joined.results().stream().map(r -> r.value()).sorted().toList();

            // Relay delivery is asynchronous: wait until both notifications land.
            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (received.size() < orders.size() && System.nanoTime() < deadline) {
                try { Thread.sleep(10); } catch (InterruptedException e) { Thread.currentThread().interrupt(); break; }
            }
            List<String> sorted = new ArrayList<>(received);
            sorted.sort(Comparator.naturalOrder());
            out.println("orders processed=" + processed);
            out.println("notifications received=" + sorted);
            if (received.size() == orders.size()) out.println("OUTBOX DEMO OK");
            return received.size();
        }
    }
}
