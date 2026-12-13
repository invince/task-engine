package io.github.invince.taskengine.spring;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import io.github.invince.taskengine.EngineManager;
import io.github.invince.taskengine.api.TaskType;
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
        "taskengine.engines.orders.concurrency=2"
})
class TaskEngineAutoConfigurationTest {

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
    }

    @Autowired
    EngineManager manager;

    @Autowired
    TaskType<Integer, Integer> doubleType;

    @Test
    void managerBeanExistsAndLocalEngineExecutes() {
        assertNotNull(manager);
        var engine = manager.engine("orders");
        assertNotNull(engine);
        Integer result = engine.call(doubleType, 21, Duration.ofSeconds(10));
        assertEquals(42, result);
    }
}
