package io.github.invince.taskengine.task.local;
import io.github.invince.taskengine.api.FatalTaskException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.model.JoinState;
import io.github.invince.taskengine.model.RetryPolicy;
import io.github.invince.taskengine.api.RetryableTaskException;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.TaskOptions;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.engine.StandardEngineBackendFactory;
import io.github.invince.taskengine.engine.EngineAssembly;
import io.github.invince.taskengine.worker.local.LocalWorkerBackendOps;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class LocalEngineTest {
    private TaskEngine engine;

    private TaskEngine newEngine(HandlerRegistry registry) {
        EngineConfig config = EngineConfig.builder()
                .queue("test-q")
                .spawnMode(SpawnMode.LAZY)
                .concurrency(2)
                .claimTimeout(Duration.ofMillis(100))
                .joinPollInterval(Duration.ofMillis(10))
                .build();
        var backend = new StandardEngineBackendFactory().of(
                new LocalTaskBackendOps("test-q", config.visibilityTimeout()),
                new LocalWorkerBackendOps());
        return EngineAssembly.of(backend, config, registry, new LocalCodec());
    }

    @BeforeEach void setUp() {}
    @AfterEach void tearDown() { if (engine != null) engine.close(); }

    @Test
    void submitJoinReturnsResultsInSubmitOrder() {
        var echo = TaskType.of("demo.echo", String.class, String.class,
                (in, ctx) -> in.toUpperCase());
        engine = newEngine(HandlerRegistry.of(echo));
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("b1"));
        fork.submit(echo, "a");
        fork.submit(echo, "b");
        fork.submit(echo, "c");
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(10)).requireAllSucceeded();
        assertEquals(List.of("A", "B", "C"), joined.results().stream().map(r -> (String) r.value()).toList());
        assertEquals(JoinState.COMPLETED, joined.state());
    }

    @Test
    void retryableFailureIsRetriedUntilSuccess() {
        AtomicInteger calls = new AtomicInteger();
        var flaky = TaskType.of("demo.flaky", String.class, String.class, (in, ctx) -> {
            if (calls.incrementAndGet() == 1) throw new RetryableTaskException("try again");
            return "ok";
        }).withRetry(RetryPolicy.exponential(3, Duration.ofMillis(10)));
        engine = newEngine(HandlerRegistry.of(flaky));
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("b2"));
        fork.submit(flaky, "x");
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(10)).requireAllSucceeded();
        assertEquals(1, joined.results().size());
        assertEquals(2, joined.results().get(0).attempts());
    }

    @Test
    void fatalFailureLandsInFailures() {
        var bad = TaskType.of("demo.bad", String.class, String.class, (in, ctx) -> {
            throw new io.github.invince.taskengine.api.FatalTaskException("nope");
        });
        engine = newEngine(HandlerRegistry.of(bad));
        engine.start();
        var fork = engine.fork(ForkOptions.defaults("b3"));
        fork.submit(bad, "x");
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(10));
        assertEquals(JoinState.COMPLETED_WITH_FAILURES, joined.state());
        assertEquals(1, joined.failures().size());
    }

    @Test
    void idempotentResubmitDoesNotDuplicate() {
        AtomicInteger calls = new AtomicInteger();
        var count = TaskType.of("demo.count", String.class, String.class, (in, ctx) -> {
            calls.incrementAndGet();
            return "ran";
        });
        engine = newEngine(HandlerRegistry.of(count));
        engine.start();
        var fork = engine.fork(ForkOptions.builder("b4").forkId(ForkId.of("batch:demo-4")).build());
        var opts = TaskOptions.builder().idempotencyKey("order:1:count").build();
        var ref1 = fork.submit(count, "x", opts);
        var ref2 = fork.submit(count, "x", opts);
        assertEquals(ref1, ref2);
        fork.seal();
        fork.join(Duration.ofSeconds(10)).requireAllSucceeded();
        assertEquals(1, calls.get());
    }

    @Test
    void callReturnsSingleResult() {
        var echo = TaskType.of("demo.echo", String.class, String.class, (in, ctx) -> in + "!");
        engine = newEngine(HandlerRegistry.of(echo));
        engine.start();
        assertEquals("hi!", engine.call(echo, "hi", Duration.ofSeconds(10)));
    }

    @Test
    void cancelForkBeforeStartNeverRunsHandler() {
        AtomicInteger calls = new AtomicInteger();
        var count = TaskType.of("demo.count", String.class, String.class, (in, ctx) -> {
            calls.incrementAndGet();
            return "ran";
        });
        engine = newEngine(HandlerRegistry.of(count));
        engine.start();
        engine.pause();
        var fork = engine.fork(ForkOptions.defaults("b5"));
        fork.submit(count, "x");
        fork.cancel();
        var joined = fork.join(Duration.ofSeconds(10));
        assertEquals(JoinState.CANCELLED, joined.state());
        assertEquals(1, joined.cancelled().size());
        assertEquals(0, calls.get());
        assertTrue(engine.status().paused());
    }
}
