package io.github.invince.taskengine.demo;

import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.Fork;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.JoinResult;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.model.RetryPolicy;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.task.local.LocalTaskEngines;
import java.io.PrintStream;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Demo-level end-to-end check of the local task backend + local worker backend.
 *
 * <p>Purpose: prove the minimal loop works on the local stack alone —
 * submit, claim, execute, ledger bookkeeping, join — without Redis or Spring.
 *
 * <p>Inputs (three scenarios, one shared local engine):
 * <ol>
 *   <li>batch: three {@code LoadReq}s (O-1, O-2, O-3) in one sealed fork;</li>
 *   <li>retry: one {@code "job"} via a flaky type that fails its first attempt;</li>
 *   <li>call: one {@code LoadReq(O-9)} via single-task {@code engine.call}.</li>
 * </ol>
 *
 * <p>Expected output:
 * <pre>
 * batch results=[data-O-1, data-O-2, data-O-3]
 * retry attempts=2 value=ok-job
 * call result=data-O-9
 * DEMO OK
 * </pre>
 * Any mismatch prints {@code DEMO FAILED (n)} and main exits non-zero.
 */
public final class LocalDemoApp {

    record LoadReq(String orderId) {}
    record Loaded(String orderId, String payload) {}

    public static void main(String[] args) {
        int failures = runDemo(System.out);
        if (failures > 0) System.exit(1);
    }

    /** Returns the number of failed checks (0 = demo passed). */
    static int runDemo(PrintStream out) {
        int failures = 0;

        TaskType<LoadReq, Loaded> load = TaskType.of("demo.load", LoadReq.class, Loaded.class,
                (req, ctx) -> new Loaded(req.orderId(), "data-" + req.orderId()));

        AtomicInteger flakyCalls = new AtomicInteger();
        TaskType<String, String> flaky = TaskType.of("demo.flaky", String.class, String.class,
                (in, ctx) -> {
                    if (flakyCalls.incrementAndGet() == 1) {
                        throw new io.github.invince.taskengine.api.RetryableTaskException("transient");
                    }
                    return "ok-" + in;
                }).withRetry(RetryPolicy.exponential(3, Duration.ofMillis(10)));

        EngineConfig config = EngineConfig.builder()
                .queue("demo-orders")
                .role(Role.FULL)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(4)
                .claimTimeout(Duration.ofMillis(100))
                .joinPollInterval(Duration.ofMillis(10))
                .build();

        try (TaskEngine engine = LocalTaskEngines.local(config, HandlerRegistry.of(load, flaky))) {
            engine.start();

            // 1) batch fork/join
            Fork<Loaded> fork = engine.fork(ForkOptions.defaults("batch-42"));
            for (String id : List.of("O-1", "O-2", "O-3")) {
                fork.submit(load, new LoadReq(id));
            }
            fork.seal();
            JoinResult<Loaded> joined = fork.join(Duration.ofSeconds(10)).requireAllSucceeded();
            out.println("batch results=" + joined.results().stream().map(r -> r.value().payload()).toList());
            if (!joined.results().stream().map(r -> r.value().payload()).toList()
                    .equals(List.of("data-O-1", "data-O-2", "data-O-3"))) failures++;

            // 2) retry then success
            Fork<String> retryFork = engine.fork(ForkOptions.defaults("retry-1"));
            retryFork.submit(flaky, "job");
            retryFork.seal();
            var retryJoined = retryFork.join(Duration.ofSeconds(10)).requireAllSucceeded();
            out.println("retry attempts=" + retryJoined.results().get(0).attempts()
                    + " value=" + retryJoined.results().get(0).value());
            if (!"ok-job".equals(retryJoined.results().get(0).value())
                    || retryJoined.results().get(0).attempts() != 2) failures++;

            // 3) single call()
            String called = engine.call(load, new LoadReq("O-9"), Duration.ofSeconds(10)).payload();
            out.println("call result=" + called);
            if (!"data-O-9".equals(called)) failures++;
        }
        out.println(failures == 0 ? "DEMO OK" : "DEMO FAILED (" + failures + ")");
        return failures;
    }
}
