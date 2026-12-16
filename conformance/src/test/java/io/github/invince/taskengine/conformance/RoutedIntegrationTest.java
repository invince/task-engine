package io.github.invince.taskengine.conformance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.TaskEngines;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.FatalTaskException;
import io.github.invince.taskengine.api.JoinOptions;
import io.github.invince.taskengine.model.JoinState;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.TaskDispatcher;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.codec.jackson.JacksonCodec;
import io.github.invince.taskengine.engine.StandardEngineBackendFactory;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.routing.RoutedEngine;
import io.github.invince.taskengine.task.local.LocalTaskEngines;
import io.github.invince.taskengine.task.redis.RedisBackendConfig;
import io.github.invince.taskengine.task.redis.RedisTaskBackendOps;
import io.github.invince.taskengine.worker.local.LocalWorkerBackendOps;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import redis.clients.jedis.HostAndPort;

/**
 * RoutedEngine integration: big inputs go to a Redis-backed engine, the rest
 * fall back to a local engine. Also covers the TaskDispatcher contract and
 * RouteDecision persistence through the Redis envelope/task-record codec.
 * Registry: conformance/conformance-tests.md (IT-06).
 */
class RoutedIntegrationTest {

    static { System.setProperty("testcontainers.ryuk.disabled", "true"); }

    static final GenericContainer<?> REDIS = createRedis();

    private static GenericContainer<?> createRedis() {
        GenericContainer<?> c = new GenericContainer<>("redis:7-alpine");
        c.setPortBindings(List.of("16379:6379"));
        return c;
    }

    @BeforeAll static void startRedis() { REDIS.start(); }
    @AfterAll static void stopRedis() { REDIS.stop(); }

    private TaskEngine small;
    private TaskEngine large;
    private RedisTaskBackendOps largeOps;
    private String largeQueue;

    private final TaskType<Integer, String> clientType = TaskType.of("route.it.echo", Integer.class, String.class,
            (in, ctx) -> in + "@client");
    private final TaskType<Integer, String> smallType = TaskType.of("route.it.echo", Integer.class, String.class,
            (in, ctx) -> {
                if (in < 0) throw new FatalTaskException("neg@" + in);
                return in + "@local";
            });
    private final TaskType<Integer, String> largeType = TaskType.of("route.it.echo", Integer.class, String.class,
            (in, ctx) -> {
                if (in < 0) throw new FatalTaskException("neg@" + in);
                return in + "@redis";
            });

    private EngineConfig config(String queue) {
        return EngineConfig.builder()
                .queue(queue)
                .role(Role.FULL)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(2)
                .claimTimeout(Duration.ofMillis(100))
                .visibilityTimeout(Duration.ofSeconds(5))
                .joinPollInterval(Duration.ofMillis(20))
                .build();
    }

    private RoutedEngine router() {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        small = LocalTaskEngines.local(config("route-it-small-" + suffix), HandlerRegistry.of(smallType));

        largeQueue = "route-it-large-" + suffix;
        var codec = JacksonCodec.cbor();
        Map<String, Class<?>> inputTypes = new HashMap<>();
        Map<String, Class<?>> resultTypes = new HashMap<>();
        inputTypes.put(largeType.id(), largeType.inputType());
        resultTypes.put(largeType.id(), largeType.resultType());
        largeOps = RedisTaskBackendOps.standalone(
                new HostAndPort(REDIS.getHost(), REDIS.getMappedPort(6379)),
                codec, inputTypes, resultTypes,
                RedisBackendConfig.builder(largeQueue)
                        .visibilityTimeout(Duration.ofSeconds(5))
                        .waitReplicas(0)
                        .promotionInterval(Duration.ofMillis(50))
                        .build());
        var be = new StandardEngineBackendFactory().of(largeOps, new LocalWorkerBackendOps());
        large = TaskEngines.of(be, config(largeQueue), HandlerRegistry.of(largeType), codec);

        small.start();
        large.start();
        return RoutedEngine.builder()
                .route("big-input", clientType, (in, opts) -> in > 100, large)
                .fallback(small)
                .build();
    }

    @AfterEach void tearDown() {
        if (small != null) small.close();
        if (large != null) large.close();
    }

    @Test
    void callRoutesBigInputToRedisAndSmallToLocal() {
        TaskDispatcher routed = router();
        assertEquals("150@redis", routed.call(clientType, 150, Duration.ofSeconds(15)));
        assertEquals("5@local", routed.call(clientType, 5, Duration.ofSeconds(15)));
    }

    @Test
    void dispatchDecisionIsPersistedInRedisLedger() {
        var routed = router();
        var ref = routed.dispatch(clientType, 200);
        assertEquals("big-input", ref.route().ruleId());
        assertEquals(largeQueue, ref.route().targetQueue());

        var record = largeOps.snapshot(ref.forkId()).tasks().get(ref.taskId());
        assertNotNull(record, "task record must exist on the Redis backend");
        assertNotNull(record.route());
        assertEquals("big-input", record.route().ruleId());
        assertEquals(largeQueue, record.route().targetQueue());
        assertNotNull(record.route().evaluatedAt());
    }

    @Test
    void explainPredictsTargetQueueWithoutSubmitting() {
        var routed = router();
        assertEquals(largeQueue, routed.explain(clientType, 101).targetQueue());
        assertEquals(small.config().queue(), routed.explain(clientType, 1).targetQueue());
    }

    @Test
    void routedForkMergesResultsAcrossLocalAndRedisInSubmitOrder() {
        var routed = router();
        var fork = routed.fork("it-routed-fork");
        fork.submit(clientType, 150);  // -> redis
        fork.submit(clientType, 5);    // -> local
        fork.submit(clientType, 250);  // -> redis
        fork.submit(clientType, 7);    // -> local
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(30)).requireAllSucceeded();
        assertEquals(List.of("150@redis", "5@local", "250@redis", "7@local"),
                joined.results().stream().map(r -> r.value()).toList(),
                "merged results must follow router-level submit order across backends");
        assertEquals(0, joined.pending());
    }

    @Test
    void routedForkMergesFailuresAcrossEngines() {
        var routed = router();
        var fork = routed.fork("it-routed-fail");
        fork.submit(clientType, 5);    // local: succeeds
        fork.submit(clientType, -150); // redis: fatal failure -> DLQ
        fork.submit(clientType, -5);   // local: fatal failure -> DLQ
        fork.seal();
        var joined = fork.join(Duration.ofSeconds(30),
                new JoinOptions(JoinOptions.FailureMode.WAIT_ALL, true, false, false));
        assertEquals(JoinState.COMPLETED_WITH_FAILURES, joined.state());
        assertEquals(1, joined.results().size());
        assertEquals(2, joined.failures().size(), "one failure from each engine: " + joined.failures());
        assertEquals(0, joined.pending());
    }
}
