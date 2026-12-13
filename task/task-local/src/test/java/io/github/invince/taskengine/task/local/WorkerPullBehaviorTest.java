package io.github.invince.taskengine.task.local;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.model.WorkerKind;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class WorkerPullBehaviorTest {
    private TaskEngine engine;

    @AfterEach void tearDown() { if (engine != null) engine.close(); }

    private EngineConfig config(SpawnMode mode, WorkerKind kind, int concurrency) {
        return EngineConfig.builder()
                .queue("pull-q")
                .spawnMode(mode)
                .defaultWorkerKind(kind)
                .concurrency(concurrency)
                .claimTimeout(Duration.ofMillis(100))
                .joinPollInterval(Duration.ofMillis(10))
                .build();
    }

    private void awaitTrue(String what, BooleanSupplier cond) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < deadline) {
            if (cond.getAsBoolean()) return;
            Thread.sleep(10);
        }
        throw new AssertionError("condition not met within 5s: " + what);
    }

    private TaskType<String, String> echoRecorder(Set<String> threadNames) {
        return TaskType.of("pull.echo", String.class, String.class, (in, ctx) -> {
            threadNames.add(Thread.currentThread().getName());
            return in;
        });
    }

    @Test
    void eagerPermanentWorkersExistBeforeAnySubmit() throws Exception {
        Set<String> threads = ConcurrentHashMap.newKeySet();
        engine = LocalTaskEngines.local(config(SpawnMode.EAGER, WorkerKind.PERMANENT, 2),
                HandlerRegistry.of(echoRecorder(threads)));
        engine.start();
        awaitTrue("eager prestart=2", () -> engine.status().activeWorkers() == 2);
    }

    @Test
    void lazyPermanentPullsOnDemandAndKeepsSlots() throws Exception {
        Set<String> threads = ConcurrentHashMap.newKeySet();
        var echo = echoRecorder(threads);
        engine = LocalTaskEngines.local(config(SpawnMode.LAZY, WorkerKind.PERMANENT, 2),
                HandlerRegistry.of(echo));
        engine.start();
        assertEquals(0, engine.status().activeWorkers(), "no workers before first submit");

        var fork = engine.fork(ForkOptions.defaults("lazy-1"));
        fork.submit(echo, "a");
        fork.submit(echo, "b");
        fork.seal();
        fork.join(Duration.ofSeconds(10)).requireAllSucceeded();
        awaitTrue("lazy pulled >=1 worker", () -> engine.status().activeWorkers() >= 1);
        long pulled = engine.status().activeWorkers();
        assertTrue(pulled <= 2);

        // idle permanent slots stay alive and are reused for the next batch
        var fork2 = engine.fork(ForkOptions.defaults("lazy-2"));
        fork2.submit(echo, "c");
        fork2.seal();
        fork2.join(Duration.ofSeconds(10)).requireAllSucceeded();
        assertTrue(engine.status().activeWorkers() >= 1, "permanent slots survive idle");
    }

    @Test
    void lazyOneshotPullsPerTaskAndExitsAfterEach() throws Exception {
        Set<String> threads = ConcurrentHashMap.newKeySet();
        var echo = echoRecorder(threads);
        engine = LocalTaskEngines.local(config(SpawnMode.LAZY, WorkerKind.ONESHOT, 2),
                HandlerRegistry.of(echo));
        engine.start();
        assertEquals(0, engine.status().activeWorkers());

        var fork = engine.fork(ForkOptions.defaults("oneshot-1"));
        fork.submit(echo, "1");
        fork.submit(echo, "2");
        fork.submit(echo, "3");
        fork.seal();
        fork.join(Duration.ofSeconds(10)).requireAllSucceeded();

        awaitTrue("oneshot slots all exited", () -> engine.status().activeWorkers() == 0);
        // 3 tasks, at most 2 concurrent slots: at least 2 distinct worker threads were needed
        assertTrue(threads.size() >= 2, "expected multiple oneshot slots, threads=" + threads);
    }

    @Test
    void explicitRequestWorkerBootstrapsOneshotSlot() throws Exception {
        Set<String> threads = ConcurrentHashMap.newKeySet();
        var echo = echoRecorder(threads);
        engine = LocalTaskEngines.local(config(SpawnMode.LAZY, WorkerKind.ONESHOT, 1),
                HandlerRegistry.of(echo));
        engine.start();
        assertEquals(0, engine.status().activeWorkers());
        engine.requestWorker(WorkerKind.ONESHOT);
        awaitTrue("bootstrap slot present", () -> engine.status().activeWorkers() == 1);

        var fork = engine.fork(ForkOptions.defaults("bootstrap-1"));
        fork.submit(echo, "x");
        fork.seal();
        fork.join(Duration.ofSeconds(10)).requireAllSucceeded();
        awaitTrue("bootstrap slot exited after task", () -> engine.status().activeWorkers() == 0);
    }
}
