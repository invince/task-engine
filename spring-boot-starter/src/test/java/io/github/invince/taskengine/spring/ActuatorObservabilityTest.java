package io.github.invince.taskengine.spring;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.EngineManager;
import io.github.invince.taskengine.api.FatalTaskException;
import io.github.invince.taskengine.api.TaskFailedException;
import io.github.invince.taskengine.api.TaskType;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@SpringBootTest(properties = {
        "taskengine.engines.orders.queue=orders",
        "taskengine.engines.orders.backend=local",
        "taskengine.engines.orders.spawn-mode=LAZY",
        "taskengine.engines.orders.concurrency=2",
        "taskengine.engines.orders.types=demo.double",
        "taskengine.engines.alerts.queue=alerts",
        "taskengine.engines.alerts.backend=local",
        "taskengine.engines.alerts.spawn-mode=LAZY",
        "taskengine.engines.alerts.concurrency=1",
        "taskengine.engines.alerts.types=demo.bad"
})
class ActuatorObservabilityTest {

    @SpringBootApplication
    static class TestApp {
        public static void main(String[] args) { SpringApplication.run(TestApp.class, args); }
    }

    @Configuration
    static class TaskConfig {
        @Bean
        TaskType<Integer, Integer> doubleType() {
            return TaskType.of("demo.double", Integer.class, Integer.class, (n, ctx) -> n * 2);
        }

        @Bean
        TaskType<String, String> badType() {
            return TaskType.of("demo.bad", String.class, String.class,
                    (in, ctx) -> { throw new FatalTaskException("boom"); });
        }
    }

    @Autowired
    EngineManager manager;

    @Autowired
    MeterRegistry meterRegistry;

    @Autowired
    TaskEngineHealthIndicator healthIndicator;

    @Autowired
    TaskType<Integer, Integer> doubleType;

    @Autowired
    TaskType<String, String> badType;

    @Test
    void healthIsUpWithPerEngineDetails() {
        var health = healthIndicator.health();
        assertEquals("UP", health.getStatus().getCode());
        @SuppressWarnings("unchecked")
        var engines = (java.util.Map<String, Object>) health.getDetails().get("engines");
        assertEquals(2, engines.size());
        assertTrue(engines.containsKey("orders"));
        assertTrue(engines.containsKey("alerts"));
        assertEquals(2, ((Number) health.getDetails().get("engineCount")).intValue());
    }

    @Test
    void countersAndGaugesAfterSuccessfulCall() {
        var engine = manager.engine("orders");
        assertEquals(42, engine.call(doubleType, 21, Duration.ofSeconds(10)));

        var submitted = meterRegistry.counter("worker.tasks.submitted",
                "queue", "orders", "type", "demo.double", "role", "FULL");
        assertEquals(1.0, submitted.count());
        var completed = meterRegistry.counter("worker.tasks.completed",
                "queue", "orders", "type", "demo.double", "outcome", "success");
        assertEquals(1.0, completed.count());

        var depth = meterRegistry.find("worker.queue.depth").tag("queue", "orders").gauge();
        assertNotNull(depth);
        assertEquals(0.0, depth.value());
        var dlq = meterRegistry.find("worker.dlq.depth").tag("queue", "orders").gauge();
        assertNotNull(dlq);
        assertEquals(0.0, dlq.value());
    }

    @Test
    void deadLetterCountersAndGaugeAfterFailure() {
        var alerts = manager.engine("alerts");
        assertThrows(TaskFailedException.class, () -> alerts.call(badType, "x", Duration.ofSeconds(10)));

        var deadLettered = meterRegistry.counter("worker.tasks.dead_lettered",
                "queue", "alerts", "type", "demo.bad", "reason", "FatalTaskException");
        assertEquals(1.0, deadLettered.count());
        var completed = meterRegistry.counter("worker.tasks.completed",
                "queue", "alerts", "type", "demo.bad", "outcome", "failure");
        assertEquals(1.0, completed.count());
        var dlq = meterRegistry.find("worker.dlq.depth").tag("queue", "alerts").gauge();
        assertNotNull(dlq);
        assertEquals(1.0, dlq.value());
    }
}
