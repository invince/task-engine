package io.github.invince.taskengine.spi;

import java.time.Instant;
import java.util.Map;

/**
 * Aggregate view over stored events for one queue since a point in time:
 * event counts by (typeId,kind) plus duration stats over terminal events.
 * This is the queryable counterpart of the in-process Micrometer counters.
 */
public record MonitorSnapshot(
        String queue, Instant since,
        Map<String, Long> countsByTypeAndKind,
        long terminalCount, long avgDurationNanos, long maxDurationNanos,
        long errorCount) {

    public long count(String typeId, MonitorEventKind kind) {
        return countsByTypeAndKind.getOrDefault(typeId + "|" + kind.name(), 0L);
    }

    public static String key(String typeId, MonitorEventKind kind) {
        return typeId + "|" + kind.name();
    }
}
