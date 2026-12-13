package io.github.invince.taskengine.monitor.local;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.spi.MonitorEvent;
import io.github.invince.taskengine.spi.MonitorEventKind;
import io.github.invince.taskengine.spi.MonitorQuery;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class InMemoryMonitorTest {

    private static MonitorEvent ev(String task, MonitorEventKind kind, long nanos, Throwable err) {
        return MonitorEvent.of("q", task, "f1", "my.type", 1, kind, err, Instant.now(), Instant.now(), nanos);
    }

    @Test
    void dedupeAndSnapshot() {
        var ops = new InMemoryMonitorBackendOps();
        ops.record(ev("t1", MonitorEventKind.SUCCEEDED, 1_000_000, null));
        ops.record(ev("t1", MonitorEventKind.SUCCEEDED, 1_000_000, null)); // dup: ignored
        ops.record(ev("t2", MonitorEventKind.DEAD_LETTERED, 3_000_000, new IllegalStateException("boom")));
        var snap = ops.snapshot("q", null);
        assertEquals(1, snap.count("my.type", MonitorEventKind.SUCCEEDED));
        assertEquals(1, snap.count("my.type", MonitorEventKind.DEAD_LETTERED));
        assertEquals(2, snap.terminalCount());
        assertEquals(2_000_000, snap.avgDurationNanos());
        assertEquals(3_000_000, snap.maxDurationNanos());
        assertEquals(1, snap.errorCount());
        assertEquals(2, ops.list(MonitorQuery.of("q").withKind(MonitorEventKind.SUCCEEDED).typeId() == null
                ? new MonitorQuery("q", null, null, null, 10) : null).size());
        assertTrue(ops.purge("q", Instant.now().plusSeconds(1)) >= 2);
        assertEquals(0, ops.snapshot("q", null).terminalCount());
    }

    @Test
    void evictionBoundsGrowth() {
        var ops = new InMemoryMonitorBackendOps(2);
        ops.record(ev("a", MonitorEventKind.STARTED, -1, null));
        ops.record(ev("b", MonitorEventKind.STARTED, -1, null));
        ops.record(ev("c", MonitorEventKind.STARTED, -1, null));
        assertEquals(2, ops.list(new MonitorQuery("q", null, null, null, 10)).size());
    }
}
