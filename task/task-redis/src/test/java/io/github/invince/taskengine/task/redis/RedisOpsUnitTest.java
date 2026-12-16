package io.github.invince.taskengine.task.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.TaskEngines;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.codec.jackson.JacksonCodec;
import io.github.invince.taskengine.engine.StandardEngineBackendFactory;
import io.github.invince.taskengine.model.ClaimRequest;
import io.github.invince.taskengine.model.Delivery;
import io.github.invince.taskengine.model.NackAction;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.worker.local.LocalWorkerBackendOps;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.HostAndPort;

/**
 * Direct module-level coverage of RedisTaskBackendOps primitives that the
 * conformance suite only exercises indirectly: claim, ack, renew,
 * visibility-timeout reclaim and nack (retry / dead letter).
 */
class RedisOpsUnitTest {
    static { System.setProperty("testcontainers.ryuk.disabled", "true"); }

    static final GenericContainer<?> REDIS = createRedis();

    private static GenericContainer<?> createRedis() {
        GenericContainer<?> c = new GenericContainer<>("redis:7-alpine");
        c.setPortBindings(List.of("16379:6379"));
        return c;
    }

    @BeforeAll static void startRedis() { REDIS.start(); }
    @AfterAll static void stopRedis() { REDIS.stop(); }

    private static final TaskType<Integer, Integer> DOUBLE =
            TaskType.of("ops.double", Integer.class, Integer.class, (n, ctx) -> n * 2);

    private String queue;
    private RedisTaskBackendOps ops;
    private TaskEngine producer;

    private void boot(Duration visibility) {
        queue = "ops-unit-" + UUID.randomUUID().toString().substring(0, 8);
        var codec = JacksonCodec.cbor();
        Map<String, Class<?>> types = Map.of("ops.double", Integer.class);
        ops = RedisTaskBackendOps.standalone(
                new HostAndPort(REDIS.getHost(), REDIS.getMappedPort(6379)),
                codec, types, types,
                RedisBackendConfig.builder(queue)
                        .visibilityTimeout(visibility)
                        .waitReplicas(0)
                        .promotionInterval(Duration.ofMillis(50))
                        .build());
        var config = EngineConfig.builder()
                .queue(queue).role(Role.PRODUCER).spawnMode(SpawnMode.LAZY).concurrency(0)
                .claimTimeout(Duration.ofMillis(100))
                .visibilityTimeout(visibility)
                .joinPollInterval(Duration.ofMillis(10))
                .build();
        producer = TaskEngines.of(
                new StandardEngineBackendFactory().of(ops, new LocalWorkerBackendOps()),
                config, HandlerRegistry.of(DOUBLE), codec);
        producer.start();
    }

    @AfterEach void tearDown() {
        if (producer != null) producer.close();
        if (ops != null) ops.close();
    }

    private String submitOne() {
        var fork = producer.fork(ForkOptions.defaults("ops-unit-fork"));
        var ref = fork.submit(DOUBLE, 21);
        fork.seal();
        return ref.taskId().value();
    }

    private Delivery claim(String consumer, Duration timeout) throws InterruptedException {
        return ops.claim(new ClaimRequest(queue, consumer, timeout, null));
    }

    private long pendingCount(String streamLane) {
        try (Jedis jedis = new Jedis(REDIS.getHost(), REDIS.getMappedPort(6379))) {
            var summary = jedis.xpending("iw2:{" + queue + "}:" + streamLane, "workers");
            return summary == null ? 0 : summary.getTotal();
        }
    }

    @Test
    void claimThenAckClearsThePendingEntry() throws Exception {
        boot(Duration.ofSeconds(5));
        String taskId = submitOne();
        Delivery d = claim("c1", Duration.ofSeconds(2));
        assertNotNull(d, "claim must return the submitted task");
        assertEquals(taskId, d.envelope().taskId().value());
        assertEquals(1, pendingCount("stream:normal"));
        ops.ack(d);
        assertEquals(0, pendingCount("stream:normal"), "ack must remove the PEL entry");
    }

    @Test
    void unackedDeliveryIsReclaimedAfterTheVisibilityTimeout() throws Exception {
        boot(Duration.ofSeconds(1));
        submitOne();
        Delivery first = claim("c1", Duration.ofSeconds(2));
        assertNotNull(first);
        Thread.sleep(1300); // past the 1s visibility timeout, no renew
        Delivery reclaimed = claim("c2", Duration.ofSeconds(3));
        assertNotNull(reclaimed, "an idle delivery must be reclaimed by another consumer");
        assertEquals(first.envelope().taskId(), reclaimed.envelope().taskId());
        assertEquals("c2", reclaimed.consumerId());
        assertTrue(reclaimed.deliveryCount() >= 2, "deliveryCount: " + reclaimed.deliveryCount());
        ops.ack(reclaimed);
    }

    @Test
    void renewResetsIdleSoTheOwnerKeepsTheLease() throws Exception {
        boot(Duration.ofSeconds(2));
        submitOne();
        Delivery d = claim("c1", Duration.ofSeconds(2));
        assertNotNull(d);
        Thread.sleep(1200);
        ops.renew(d);          // idle reset to zero
        Thread.sleep(1200);    // still < 2s since the renew
        assertNull(claim("c2", Duration.ofMillis(300)),
                "a renewed delivery must not be reclaimable before the visibility timeout elapses again");
        ops.ack(d);
    }

    @Test
    void nackRetryReturnsTheTaskToTheStream() throws Exception {
        boot(Duration.ofSeconds(5));
        String taskId = submitOne();
        Delivery d = claim("c1", Duration.ofSeconds(2));
        assertNotNull(d);
        ops.nack(d, NackAction.RETRY);
        assertEquals(0, pendingCount("stream:normal"), "nack must release the PEL entry");
        Delivery again = claim("c1", Duration.ofSeconds(3));
        assertNotNull(again, "retried task must be claimable again after promotion");
        assertEquals(taskId, again.envelope().taskId().value());
        ops.ack(again);
    }

    @Test
    void nackDeadLetterWritesToTheDlq() throws Exception {
        boot(Duration.ofSeconds(5));
        submitOne();
        Delivery d = claim("c1", Duration.ofSeconds(2));
        assertNotNull(d);
        ops.nack(d, NackAction.DEAD_LETTER);
        assertEquals(0, pendingCount("stream:normal"));
        try (Jedis jedis = new Jedis(REDIS.getHost(), REDIS.getMappedPort(6379))) {
            assertEquals(1, jedis.xlen("iw2:{" + queue + "}:dlq"));
        }
    }
}
