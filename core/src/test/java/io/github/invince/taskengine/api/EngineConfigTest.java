package io.github.invince.taskengine.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.model.WorkerKind;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class EngineConfigTest {
    @Test
    void defaultsAreApplied() {
        var c = EngineConfig.builder().queue("q").build();
        assertEquals("iw2:", c.keyPrefix());
        assertEquals(WorkerKind.PERMANENT, c.defaultWorkerKind());
        assertEquals(SpawnMode.EAGER, c.spawnMode());
        assertEquals(Duration.ofHours(24), c.defaultForkRetention());
        assertEquals("default", c.consumerGroup());
        assertEquals(1, c.schemaVersion());
    }

    @Test
    void concurrencyAliasSetsMaxSlots() {
        var c = EngineConfig.builder().queue("q").concurrency(7).build();
        assertEquals(7, c.maxSlots());
    }

    @Test
    void eagerUnlimitedRejected() {
        assertThrows(IllegalArgumentException.class, () ->
                EngineConfig.builder().queue("q").spawnMode(SpawnMode.EAGER).concurrency(-1).build());
    }

    @Test
    void eagerOneshotRejected() {
        assertThrows(IllegalArgumentException.class, () ->
                EngineConfig.builder().queue("q").spawnMode(SpawnMode.EAGER)
                        .defaultWorkerKind(WorkerKind.ONESHOT).build());
    }

    @Test
    void queueRequired() {
        assertThrows(IllegalArgumentException.class, () -> EngineConfig.builder().build());
    }
}
