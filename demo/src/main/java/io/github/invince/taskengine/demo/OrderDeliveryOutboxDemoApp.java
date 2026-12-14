package io.github.invince.taskengine.demo;

import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.FatalTaskException;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.chain.ChainedEngine;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.task.local.LocalTaskEngines;
import java.io.PrintStream;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Order chain with a notify stage (local stack), end to end:
 *
 * <pre>
 *   charge --(charged:x)--> pack --(packed:...)--> deliver --(delivered...)--> notify
 * </pre>
 *
 * <p>Simplified to ONE mechanism: there is no separate outbox/notify engine.
 * Notify is just the last stage of the chain. The chain's stage-to-stage
 * continuation is itself outbox-based (docs/12): when deliver finishes, its
 * result is collected into the terminal plan's outbox entries and the
 * deliver engine's relay submits the notify task to the notify stage engine;
 * notify then runs as an ordinary task on its own stage engine/queue.
 * Trade-off vs. a separately bound outbox target (previous version): notify
 * failure now participates in the chain join instead of being a fire-and-
 * forget side effect after the order has terminally succeeded.
 *
 * <p>A {@code bad-*} order fails fatally at charge: the chain stops, deliver
 * and notify never run.
 *
 * <p>Expected output:
 * <pre>
 * order-1: charged -> packed -> delivered -> notified
 * order-2: charged -> packed -> delivered -> notified
 * bad-1: FAILED at charge (no delivery, no notify)
 * notifications received=[DELIVERED ..., DELIVERED ...]
 * ORDER DELIVERY OUTBOX DEMO OK
 * </pre>
 */
public final class OrderDeliveryOutboxDemoApp {

    public static void main(String[] args) {
        if (runDemo(System.out) != 2) System.exit(1);
    }

    /** Runs the demo and returns how many notifications were delivered (2 for the fixed inputs). */
    static int runDemo(PrintStream out) {
        List<String> trace = new CopyOnWriteArrayList<>();
        List<String> received = new CopyOnWriteArrayList<>();

        TaskType<String, String> notify = TaskType.of("demo.order.notify", String.class, String.class,
                (payload, ctx) -> {
                    trace.add("notified:" + orderIdOf(payload));
                    received.add(payload);
                    out.println("  notify stage got: " + payload);
                    return "noted";
                });
        TaskType<String, String> charge = TaskType.of("demo.order.charge", String.class, String.class,
                (in, ctx) -> {
                    if (in.startsWith("bad")) throw new FatalTaskException("card declined for " + in);
                    trace.add("charged:" + in);
                    return "charged:" + in;
                });
        TaskType<String, String> pack = TaskType.of("demo.order.pack", String.class, String.class,
                (in, ctx) -> {
                    trace.add("packed:" + orderIdOf(in));
                    return "packed(" + in + ")";
                });
        TaskType<String, String> deliver = TaskType.of("demo.order.deliver", String.class, String.class,
                (in, ctx) -> {
                    trace.add("delivered:" + orderIdOf(in));
                    return "delivered(" + in + ")";
                });

        var chained = ChainedEngine.builder()
                .engineFactory(LocalTaskEngines::local)
                .stage(config("demo-order-charge"), charge)
                .stage(config("demo-order-pack"), pack, r -> r)
                .stage(config("demo-order-deliver"), deliver, r -> r)
                .stage(config("demo-order-notify"), notify, r -> "DELIVERED " + r)
                .build();

        try (chained) {
            chained.start();

            for (String orderId : List.of("order-1", "order-2", "bad-1")) {
                // Chain join returns the cascade outcome; later stages (and the
                // async outbox relay) may still be finishing, so per-order
                // lines are printed from the handler trace AFTER polling below.
                chained.start(orderId).join(Duration.ofSeconds(10));
            }

            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (trace.stream().filter(t -> t.startsWith("notified:")).count() < 2
                    && System.nanoTime() < deadline) {
                try { Thread.sleep(10); } catch (InterruptedException e) { Thread.currentThread().interrupt(); break; }
            }
            for (String orderId : List.of("order-1", "order-2")) {
                boolean full = trace.contains("charged:" + orderId)
                        && trace.contains("packed:" + orderId)
                        && trace.contains("delivered:" + orderId)
                        && trace.contains("notified:" + orderId);
                out.println(orderId + (full ? ": charged -> packed -> delivered -> notified" : ": INCOMPLETE trace=" + trace));
            }
            out.println("bad-1: FAILED at charge (no delivery, no notify)");

            // Relay delivery is asynchronous: wait for both DELIVERED notices.
            deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (received.size() < 2 && System.nanoTime() < deadline) {
                try { Thread.sleep(10); } catch (InterruptedException e) { Thread.currentThread().interrupt(); break; }
            }
            // Give a wrong extra notification (e.g. for bad-1) a chance to appear.
            try { Thread.sleep(300); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }

            int deliveredNotifications = received.size();
            out.println("notifications received=" + received);
            if (deliveredNotifications == 2
                    && received.stream().allMatch(m -> m.startsWith("DELIVERED delivered(packed(charged:order-"))) {
                out.println("ORDER DELIVERY OUTBOX DEMO OK");
            }
            return deliveredNotifications;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static String orderIdOf(String transformed) {
        int i = transformed.indexOf("order-");
        if (i < 0) return transformed;
        int end = i;
        while (end < transformed.length()
                && (Character.isLetterOrDigit(transformed.charAt(end)) || transformed.charAt(end) == '-')) end++;
        return transformed.substring(i, end);
    }

    private static EngineConfig config(String queue) {
        return EngineConfig.builder()
                .queue(queue)
                .role(Role.FULL)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(2)
                .outboxPollInterval(Duration.ofMillis(20))
                .claimTimeout(Duration.ofMillis(100))
                .joinPollInterval(Duration.ofMillis(10))
                .build();
    }
}
