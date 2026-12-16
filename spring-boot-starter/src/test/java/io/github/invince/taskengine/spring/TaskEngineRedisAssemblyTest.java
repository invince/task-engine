package io.github.invince.taskengine.spring;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.github.invince.taskengine.EngineManager;
import io.github.invince.taskengine.api.TaskType;
import java.time.Duration;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;

/**
 * Starter Redis assembly against a real Redis container: properties bind, the
 * shared Jedis pool is created, and an engine wired with backend=redis
 * actually executes a task end-to-end (submit, worker, ledger, result).
 */
@SpringBootTest(properties = {
        "taskengine.engines.orders.queue=orders",
        "taskengine.engines.orders.backend=redis",
        "taskengine.engines.orders.spawn-mode=LAZY",
        "taskengine.engines.orders.concurrency=2",
        "taskengine.redis.wait-replicas=0"
})
class TaskEngineRedisAssemblyTest {

    static { System.setProperty("testcontainers.ryuk.disabled", "true"); }

    static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @BeforeAll static void startRedis() { REDIS.start(); }
    @AfterAll static void stopRedis() { REDIS.stop(); }

    @DynamicPropertySource
    static void redisProps(DynamicPropertyRegistry registry) {
        registry.add("taskengine.redis.host", REDIS::getHost);
        registry.add("taskengine.redis.port", () -> REDIS.getMappedPort(6379));
    }

    @SpringBootApplication
    static class TestApp {
        public static void main(String[] args) { SpringApplication.run(TestApp.class, args); }
    }

    @Configuration
    static class TaskConfig {
        @Bean
        TaskType<Integer, Integer> doubleType() {
            return TaskType.of("redis.double", Integer.class, Integer.class, (n, ctx) -> n * 2);
        }
    }

    @Autowired EngineManager manager;
    @Autowired TaskType<Integer, Integer> doubleType;

    @Test
    void redisBackedEngineExecutesThroughTheStarterAssembly() {
        var engine = manager.engine("orders");
        assertEquals(42, engine.call(doubleType, 21, Duration.ofSeconds(30)));
    }
}
