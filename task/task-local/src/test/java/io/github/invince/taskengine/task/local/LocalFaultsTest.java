package io.github.invince.taskengine.task.local;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.RetryableTaskException;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.model.RetryPolicy;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.SpawnMode;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Fault-injection tests (docs/04 §1.2, docs/03 §13, docs/08 §3) using
 * {@link LocalFaults}: crashes after the terminal plan lands but before ack
 * must rely on redelivery fencing (SKIP_TERMINAL/SKIP_STALE) — no double
 * accounting, at most one extra execution.
 */
class LocalFaultsTest {

    private TaskEngine engine;

    @AfterEach
    void tearDown() {
        LocalFaults.reset();
        if (engine != null) engine.close();
    }

    private EngineConfig config() {
        return EngineConfig.builder()
                .queue("faults-" + UUID.randomUUID().toString().substring(0, 8))
                .role(Role.FULL)
                .spawnMode(SpawnMode.EAGER)
                .concurrency(2)
                .claimTimeout(Duration.ofMillis(100))
                .visibilityTimeout(Duration.ofMillis(600))
                .joinPollInterval(Duration.ofMillis(10))
                .build();
    }

    private void awaitTrue(String what, BooleanSupplier cond) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (System.nanoTime() < deadline) {
            if (cond.getAsBoolean()) return;
            Thread.sleep(20);
        }
        throw new AssertionError("condition not met within 10s: " + what);
    }

    // F1: crash after onSucceed applied, before ack. Redelivery must be
    // fenced by onStart (SKIP_TERMINAL): handler runs once, result once.
    @Test
    void crashAfterExecuteRedeliveryDoesNotDoubleCount() throws Exception {
        AtomicInteger executions = new AtomicInteger();
        var type = TaskType.of("fault.crash", String.class, String.class, (in, ctx) -> {
            if (executions.incrementAndGet() == 1) {
                LocalFaults.crashAfterExecute();
                LocalFaults.pauseRenewal();
            }
            return "ok";
        });
        engine = LocalTaskEngines.local(config(), HandlerRegistry.of(type));
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("fault-f1"));
        fork.submit(type, "x");
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(15)).requireAllSucceeded();
        assertEquals(List.of("ok"), joined.results().stream().map(r -> r.value()).toList());
        // Redelivery happens after lease expiry; wait until it is acked away.
        awaitTrue("redelivered copy acked (inFlight drains)",
                () -> engine.status().broker().inFlight() == 0);
        assertEquals(1, executions.get(), "handler must execute exactly once");
    }

    // F2: crash after the delayed retry copy is written, before the original
    // ack. The delayed copy executes once more; the result is still recorded
    // exactly once and the original redelivery is fenced.
    @Test
    void crashAfterDelayedCopyWrittenExecutesAtMostOnceMore() throws Exception {
        AtomicInteger executions = new AtomicInteger();
        var type = TaskType.of("fault.delayed", String.class, String.class, (in, ctx) -> {
            if (executions.incrementAndGet() == 1) {
                LocalFaults.crashAfterExecute();
                LocalFaults.pauseRenewal();
                throw new RetryableTaskException("again");
            }
            return "ok";
        }).withRetry(RetryPolicy.fixed(3, Duration.ofMillis(100)));
        engine = LocalTaskEngines.local(config(), HandlerRegistry.of(type));
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("fault-f2"));
        fork.submit(type, "x");
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(15)).requireAllSucceeded();
        assertEquals(List.of("ok"), joined.results().stream().map(r -> r.value()).toList());
        awaitTrue("original delivery redelivered and acked",
                () -> engine.status().broker().inFlight() == 0);
        assertEquals(2, executions.get(),
                "exactly one extra execution from the delayed copy, no more");
    }

    // failLedgerWriteOnce: the terminal apply fails atomically once, the core
    // retry loop recomputes; the task still settles with one execution/result.
    @Test
    void failLedgerWriteOnceIsRetriedAtomically() throws Exception {
        AtomicInteger executions = new AtomicInteger();
        var type = TaskType.of("fault.ledger", String.class, String.class, (in, ctx) -> {
            executions.incrementAndGet();
            LocalFaults.failLedgerWriteOnce();
            return "ok";
        });
        engine = LocalTaskEngines.local(config(), HandlerRegistry.of(type));
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("fault-ledger"));
        fork.submit(type, "x");
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(15)).requireAllSucceeded();
        assertEquals(List.of("ok"), joined.results().stream().map(r -> r.value()).toList());
        assertEquals(1, executions.get());
    }

    // dropNextAck + pauseRenewal: an un-acked delivery whose lease is not
    // renewed gets reclaimed promptly (visibility-scale, not tens of seconds),
    // the reclaiming attempt wins, and the stale attempt is fenced out.
    @Test
    void pausedRenewalLeaseReclaimedPromptlyAndStaleFenced() throws Exception {
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        AtomicInteger executions = new AtomicInteger();
        var type = TaskType.of("fault.reclaim", String.class, String.class, (in, ctx) -> {
            int n = executions.incrementAndGet();
            if (n == 1) {
                LocalFaults.pauseRenewal();
                firstStarted.countDown();
                if (!releaseFirst.await(30, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("latch timeout");
                }
                return "stale";
            }
            return "fresh";
        });
        engine = LocalTaskEngines.local(config(), HandlerRegistry.of(type));
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("fault-reclaim"));
        fork.submit(type, "x");
        fork.seal();
        assertTrue(firstStarted.await(10, TimeUnit.SECONDS));
        long t0 = System.nanoTime();
        var joined = fork.join(Duration.ofSeconds(15));
        long elapsedMs = (System.nanoTime() - t0) / 1_000_000;
        assertEquals(List.of("fresh"), joined.results().stream().map(r -> r.value()).toList());
        assertTrue(elapsedMs < 10_000,
                "reclaim must happen at visibility scale, took " + elapsedMs + "ms");
        releaseFirst.countDown();
        Thread.sleep(500);
        var again = fork.join(Duration.ofSeconds(5));
        assertEquals(List.of("fresh"), again.results().stream().map(r -> r.value()).toList(),
                "stale attempt must not append a second result");
        assertEquals(2, executions.get());
    }
}
