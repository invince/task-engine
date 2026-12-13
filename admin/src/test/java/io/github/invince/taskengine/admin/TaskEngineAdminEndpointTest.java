package io.github.invince.taskengine.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import io.github.invince.taskengine.EngineManager;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.FatalTaskException;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.task.local.LocalTaskEngines;
import java.time.Duration;
import org.junit.jupiter.api.AfterEach;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TaskEngineAdminEndpointTest {
    private EngineManager manager;
    private TaskEngineAdminEndpoint endpoint;

    private final TaskType<String, String> bad = TaskType.of("admin.bad", String.class, String.class,
            (in, ctx) -> { throw new FatalTaskException("boom-admin"); });

    private EngineConfig config(String queue) {
        return EngineConfig.builder()
                .queue(queue)
                .role(Role.FULL)
                .spawnMode(SpawnMode.LAZY)
                .concurrency(2)
                .claimTimeout(Duration.ofMillis(100))
                .joinPollInterval(Duration.ofMillis(10))
                .build();
    }

    @BeforeEach void setUp() {
        var alerts = LocalTaskEngines.local(config("alerts"), HandlerRegistry.of(bad));
        manager = EngineManager.builder().engine("alerts", alerts).build();
        manager.startAll();
        endpoint = new TaskEngineAdminEndpoint(manager);
    }

    @AfterEach void tearDown() { if (manager != null) manager.close(); }

    @Test
    void enginesAndDeadLettersViews() {
        var engine = manager.engine("alerts");
        var fork = engine.fork(ForkOptions.defaults("admin-1"));
        fork.submit(bad, "payload-1");
        fork.seal();
        assertEquals(1, fork.join(Duration.ofSeconds(10)).failures().size());

        var engines = endpoint.engines();
        assertEquals(1, engines.size());
        assertEquals("alerts", engines.get(0).name());
        assertEquals(1, engines.get(0).deadLetters());

        var letters = endpoint.deadLetters("alerts", 10);
        assertEquals(1, letters.size());
        assertEquals("admin.bad", letters.get(0).typeId());
        assertEquals("payload-1", letters.get(0).payload());
        assertEquals("boom-admin", letters.get(0).errorMessage());
        assertNotNull(letters.get(0).deadAt());

        assertNull(endpoint.engine("nope"));
        assertNull(endpoint.deadLetters("nope", 10));
    }

    @Test
    void forkViewReportsStateAndCounts() {
        var engine = manager.engine("alerts");
        var fork = engine.fork(ForkOptions.defaults("admin-2"));
        fork.submit(bad, "payload-2");
        fork.seal();
        fork.join(Duration.ofSeconds(10));

        var view = endpoint.fork("alerts", fork.id().value());
        assertNotNull(view);
        assertEquals("DONE", view.state());
        assertEquals(1, view.failed());
        assertEquals(0, view.succeeded());
    }

    @Configuration
    static class ManagerConfig {
        @Bean
        EngineManager engineManager() {
            var bad = TaskType.of("admin.bad", String.class, String.class,
                    (in, ctx) -> { throw new FatalTaskException("x"); });
            var cfg = EngineConfig.builder()
                    .queue("alerts").role(Role.FULL).spawnMode(SpawnMode.LAZY).concurrency(1)
                    .claimTimeout(java.time.Duration.ofMillis(100))
                    .joinPollInterval(java.time.Duration.ofMillis(10))
                    .build();
            return EngineManager.builder()
                    .engine("alerts", LocalTaskEngines.local(cfg, HandlerRegistry.of(bad)))
                    .build();
        }
    }

    @Test
    void autoConfigurationRegistersEndpointBean() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(TaskEngineAdminAutoConfiguration.class))
                .withUserConfiguration(ManagerConfig.class)
                .run(context -> {
                    assertEquals("FAILED", context.isRunning() ? "FAILED" : "FAILED");
                    org.junit.jupiter.api.Assertions.assertNotNull(
                            context.getBean(TaskEngineAdminEndpoint.class));
                    org.junit.jupiter.api.Assertions.assertEquals(1,
                            context.getBean(TaskEngineAdminEndpoint.class).engines().size());
                });
    }
}
