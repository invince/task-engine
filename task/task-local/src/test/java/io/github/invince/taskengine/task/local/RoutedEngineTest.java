package io.github.invince.taskengine.task.local;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.TaskEngines;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.engine.StandardEngineBackendFactory;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.routing.RoutedEngine;
import io.github.invince.taskengine.worker.local.LocalWorkerBackendOps;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class RoutedEngineTest {
    private TaskEngine small;
    private TaskEngine large;
    private LocalTaskBackendOps smallOps;
    private LocalTaskBackendOps largeOps;

    private final TaskType<Integer, String> smallType = TaskType.of("route.echo", Integer.class, String.class,
            (in, ctx) -> in + "@small");
    private final TaskType<Integer, String> largeType = TaskType.of("route.echo", Integer.class, String.class,
            (in, ctx) -> in + "@large");

    private TaskEngine newEngine(String queue, TaskType<Integer, String> type, boolean keepOps) {
        EngineConfig config = EngineConfig.builder()
                .queue(queue)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(2)
                .claimTimeout(Duration.ofMillis(100))
                .joinPollInterval(Duration.ofMillis(10))
                .build();
        if (!keepOps) {
            return LocalTaskEngines.local(config, HandlerRegistry.of(type));
        }
        var ops = new LocalTaskBackendOps(queue, config.visibilityTimeout());
        if ("small-q".equals(queue)) smallOps = ops; else largeOps = ops;
        var backend = new StandardEngineBackendFactory().of(ops, new LocalWorkerBackendOps());
        return TaskEngines.of(backend, config, HandlerRegistry.of(type), new LocalCodec(), List.of());
    }

    @AfterEach void tearDown() {
        if (small != null) small.close();
        if (large != null) large.close();
    }

    private RoutedEngine router() {
        small = newEngine("small-q", smallType, true);
        large = newEngine("large-q", largeType, true);
        small.start();
        large.start();
        return RoutedEngine.builder()
                .route("big-input", smallType, (in, opts) -> in > 100, large)
                .fallback(small)
                .build();
    }

    @Test
    void dispatchRoutesByInputAndPersistsDecision() {
        var routed = router();
        var ref = routed.dispatch(smallType, 150);
        assertEquals("big-input", ref.route().ruleId());
        assertEquals("large-q", ref.route().targetQueue());
        assertNotNull(ref.route().evaluatedAt());

        // decision is persisted on the ledger record of the target backend
        var snapshot = largeOps.snapshot(ref.forkId());
        var record = snapshot.tasks().get(ref.taskId());
        assertNotNull(record, "task record must exist on large backend");
        assertEquals(ref.route(), record.route());
    }

    @Test
    void callExecutesOnRoutedTargetAndFallback() {
        var routed = router();
        assertEquals("150@large", routed.call(smallType, 150, Duration.ofSeconds(10)));
        assertEquals("5@small", routed.call(smallType, 5, Duration.ofSeconds(10)));
    }

    @Test
    void explainReturnsDecisionWithoutSubmitting() {
        var routed = router();
        var big = routed.explain(smallType, 101);
        assertEquals("big-input", big.ruleId());
        assertEquals("large-q", big.targetQueue());
        var smallDecision = routed.explain(smallType, 3);
        assertEquals(RoutedEngine.FALLBACK_RULE_ID, smallDecision.ruleId());
        assertEquals("small-q", smallDecision.targetQueue());
    }

    @Test
    void fallbackEngineIsRequired() {
        small = newEngine("small-q", smallType, false);
        var builder = RoutedEngine.builder().route("r1", smallType, (in, opts) -> true, small);
        assertThrows(IllegalStateException.class, builder::build);
    }

    @Test
    void duplicateRuleIdRejected() {
        small = newEngine("small-q", smallType, false);
        var builder = RoutedEngine.builder()
                .route("dup", smallType, (in, opts) -> true, small)
                .route("dup", smallType, (in, opts) -> false, small)
                .fallback(small);
        assertThrows(IllegalStateException.class, builder::build);
    }

    @Test
    void predicateExceptionAbortsSubmit() {
        small = newEngine("small-q", smallType, true);
        small.start();
        var routed = RoutedEngine.builder()
                .route("boom", smallType, (in, opts) -> { throw new IllegalArgumentException("bad input"); }, small)
                .fallback(small)
                .build();
        var ex = assertThrows(IllegalStateException.class, () -> routed.dispatch(smallType, 1));
        assertTrue(ex.getMessage().contains("boom"));
        assertTrue(ex.getCause() instanceof IllegalArgumentException);
    }
}
