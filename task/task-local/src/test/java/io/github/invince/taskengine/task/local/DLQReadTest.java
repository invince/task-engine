package io.github.invince.taskengine.task.local;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.TaskEngines;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.FatalTaskException;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.engine.StandardEngineBackendFactory;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.worker.local.LocalWorkerBackendOps;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

class DLQReadTest {
    private TaskEngine engine;

    @AfterEach void tearDown() { if (engine != null) engine.close(); }

    @Test
    void deadLettersAreReadableViaBackendAndEngineFacade() {
        var bad = TaskType.of("dlq.bad", String.class, String.class,
                (in, ctx) -> { throw new FatalTaskException("boom-dlq"); });
        EngineConfig config = EngineConfig.builder()
                .queue("dlq-read-q")
                .spawnMode(SpawnMode.LAZY)
                .concurrency(2)
                .claimTimeout(Duration.ofMillis(100))
                .joinPollInterval(Duration.ofMillis(10))
                .build();
        var ops = new LocalTaskBackendOps(config.queue(), config.visibilityTimeout());
        var backend = new StandardEngineBackendFactory().of(ops, new LocalWorkerBackendOps());
        engine = TaskEngines.of(backend, config, HandlerRegistry.of(bad), new LocalCodec(), List.of());
        engine.start();

        var fork = engine.fork(ForkOptions.defaults("dlq-1"));
        fork.submit(bad, "payload-1");
        fork.seal();
        assertEquals(1, fork.join(Duration.ofSeconds(10)).failures().size());

        // backend SPI read
        var entries = ops.listDeadLetters(10);
        assertEquals(1, entries.size());
        var entry = entries.get(0);
        assertEquals("dlq.bad", entry.envelope().typeId());
        assertEquals("payload-1", entry.envelope().payload());
        assertEquals("boom-dlq", entry.error().message());
        assertTrue(entry.error().type().contains("FatalTaskException"), entry.error().type());
        assertNotNull(entry.deadAt());

        // engine facade delegates to the same read
        assertEquals(entries, engine.listDeadLetters(10));
        assertEquals(0, engine.listDeadLetters(0).size());
    }
}
