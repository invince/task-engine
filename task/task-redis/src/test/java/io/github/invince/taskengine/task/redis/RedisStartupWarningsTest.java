package io.github.invince.taskengine.task.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.codec.jackson.JacksonCodec;
import java.util.Map;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;

/** Startup pool-vs-concurrency validation (no Redis connection needed). */
class RedisStartupWarningsTest {

    private RedisTaskBackendOps opsWithPoolMax(int maxTotal) {
        JedisPoolConfig poolConfig = new JedisPoolConfig();
        poolConfig.setMaxTotal(maxTotal);
        poolConfig.setMaxIdle(maxTotal);
        poolConfig.setMinIdle(0);
        var pool = new JedisPool(poolConfig, "127.0.0.1", 6399);
        var config = RedisBackendConfig.builder("warnq").schedulerEnabled(false).build();
        return new RedisTaskBackendOps(pool, JacksonCodec.cbor(),
                Map.of("t", String.class), Map.of("t", String.class), config);
    }

    @Test
    void warnsWhenPoolCannotCoverWorkersPlusHeadroom() {
        var ops = opsWithPoolMax(8);
        try {
            var warnings = ops.startupWarnings(8);
            assertEquals(1, warnings.size(), warnings.toString());
            assertTrue(warnings.get(0).contains("maxTotal=8"), warnings.get(0));
            assertTrue(warnings.get(0).contains("maxSlots=8"), warnings.get(0));
        } finally {
            ops.close();
        }
    }

    @Test
    void silentWhenPoolSizedForWorkersPlusHeadroom() {
        var ops = opsWithPoolMax(64);
        try {
            assertTrue(ops.startupWarnings(8).isEmpty());
            assertTrue(ops.startupWarnings(56).isEmpty());
            assertEquals(1, ops.startupWarnings(57).size(), "57 + headroom 8 > 64 must warn");
        } finally {
            ops.close();
        }
    }

    @Test
    void warnsForUnboundedConcurrency() {
        var ops = opsWithPoolMax(64);
        try {
            var warnings = ops.startupWarnings(-1);
            assertEquals(1, warnings.size(), warnings.toString());
            assertTrue(warnings.get(0).contains("unbounded"), warnings.get(0));
        } finally {
            ops.close();
        }
    }
}
