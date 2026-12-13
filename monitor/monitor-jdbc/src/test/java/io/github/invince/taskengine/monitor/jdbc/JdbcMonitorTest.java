package io.github.invince.taskengine.monitor.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.spi.MonitorEvent;
import io.github.invince.taskengine.spi.MonitorEventKind;
import io.github.invince.taskengine.spi.MonitorQuery;
import java.time.Instant;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class JdbcMonitorTest {

    private JdbcMonitorBackendOps ops;

    @BeforeEach
    void setUp() {
        var ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:monitor" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
        ops = new JdbcMonitorBackendOps(ds);
        ops.createSchema();
    }

    private static MonitorEvent ev(String task, MonitorEventKind kind, long nanos, Throwable err) {
        return MonitorEvent.of("q", task, "f1", "my.type", 1, kind, err, Instant.now(), Instant.now(), nanos);
    }

    @Test
    void recordDedupeListSnapshotPurge() {
        ops.record(ev("t1", MonitorEventKind.SUCCEEDED, 1_000_000, null));
        ops.record(ev("t1", MonitorEventKind.SUCCEEDED, 9_999_999, null)); // dup key: ignored
        ops.record(ev("t2", MonitorEventKind.DEAD_LETTERED, 3_000_000, new IllegalStateException("boom")));
        var snap = ops.snapshot("q", null);
        assertEquals(1, snap.count("my.type", MonitorEventKind.SUCCEEDED));
        assertEquals(2, snap.terminalCount());
        assertEquals(2_000_000, snap.avgDurationNanos());
        assertEquals(1, snap.errorCount());

        var failed = ops.list(new MonitorQuery("q", null, MonitorEventKind.DEAD_LETTERED, null, 10));
        assertEquals(1, failed.size());
        assertEquals("IllegalStateException", failed.get(0).errorType());
        assertEquals("t2", failed.get(0).taskId());

        assertTrue(ops.purge("q", Instant.now().plusSeconds(1)) >= 2);
        assertEquals(0, ops.snapshot("q", null).terminalCount());
    }
}
