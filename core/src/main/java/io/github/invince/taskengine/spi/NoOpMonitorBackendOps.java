package io.github.invince.taskengine.spi;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/** Monitoring disabled (default when no monitor store is wired). */
public final class NoOpMonitorBackendOps implements MonitorBackendOps {
    @Override public void record(MonitorEvent event) {}
    @Override public List<MonitorEvent> list(MonitorQuery query) { return List.of(); }
    @Override public MonitorSnapshot snapshot(String queue, Instant since) {
        return new MonitorSnapshot(queue, since, Map.of(), 0, 0, 0, 0);
    }
    @Override public void close() {}
}
