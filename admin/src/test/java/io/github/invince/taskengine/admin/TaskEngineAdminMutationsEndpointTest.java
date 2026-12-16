package io.github.invince.taskengine.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.EngineManager;
import io.github.invince.taskengine.TaskEngine;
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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

/**
 * Opt-in mutating admin endpoint: DLQ replay/discard with audit-friendly
 * returns, plus the property gate (default off keeps the read-only posture).
 */
class TaskEngineAdminMutationsEndpointTest {
    private EngineManager manager;
    private TaskEngineAdminMutationsEndpoint endpoint;

    /** Armed = every execution fails (dead-letters); disarmed = succeeds (replayed task). */
    private final java.util.concurrent.atomic.AtomicBoolean armed = new java.util.concurrent.atomic.AtomicBoolean(true);
    private final TaskType<String, String> bad = TaskType.of("admin.mut.bad", String.class, String.class,
            (in, ctx) -> {
                if (armed.get()) throw new FatalTaskException("boom-mut");
                return in + "!";
            });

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
        var alerts = LocalTaskEngines.local(config("mut-alerts"), HandlerRegistry.of(bad));
        manager = EngineManager.builder().engine("alerts", alerts).build();
        manager.startAll();
        endpoint = new TaskEngineAdminMutationsEndpoint(manager);
    }

    @AfterEach void tearDown() { if (manager != null) manager.close(); }

    private String deadLetterOne() {
        TaskEngine engine = manager.engine("alerts");
        var fork = engine.fork(ForkOptions.defaults("mut-fork"));
        var ref = fork.submit(bad, "payload");
        fork.seal();
        assertEquals(1, fork.join(Duration.ofSeconds(10)).failures().size());
        return ref.taskId().value();
    }

    @Test
    void replayRemovesTheLetterAndReturnsASealedFork() {
        String taskId = deadLetterOne();
        armed.set(false); // the replayed task must succeed, so no new letter appears
        String newFork = endpoint.replayDeadLetter("alerts", taskId);
        assertNotNull(newFork);
        assertEquals(0, manager.engine("alerts").listDeadLetters(10).size(),
                "replay must remove the original dead letter");
        assertTrue(endpoint.discarded("alerts", 10).isEmpty());
    }

    @Test
    void discardKeepsTheReasonForAudit() {
        String taskId = deadLetterOne();
        assertTrue(endpoint.discardDeadLetter("alerts", taskId, "test cleanup"));
        assertEquals(0, manager.engine("alerts").listDeadLetters(10).size());
        var discarded = endpoint.discarded("alerts", 10);
        assertEquals(1, discarded.size());
        assertTrue(discarded.get(0).contains(taskId));
        assertTrue(discarded.get(0).contains("test cleanup"));
        // Discard is not replay: nothing was resubmitted.
        assertEquals(0, manager.engine("alerts").status().broker().ready());
    }

    @Test
    void unknownEngineIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> endpoint.replayDeadLetter("nope", "t1"));
        assertThrows(IllegalArgumentException.class, () -> endpoint.discardDeadLetter("nope", "t1", "r"));
    }

    @Test
    void endpointRegistrationIsPropertyGated() {
        var runner = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(TaskEngineAdminAutoConfiguration.class))
                .withBean("engineManager", EngineManager.class, () -> manager);
        runner.run(ctx -> assertEquals(0,
                ctx.getBeansOfType(TaskEngineAdminMutationsEndpoint.class).size(),
                "default must stay read-only"));
        runner.withPropertyValues("taskengine.admin.mutations-enabled=true")
                .run(ctx -> assertEquals(1, ctx.getBeansOfType(TaskEngineAdminMutationsEndpoint.class).size()));
    }
}
