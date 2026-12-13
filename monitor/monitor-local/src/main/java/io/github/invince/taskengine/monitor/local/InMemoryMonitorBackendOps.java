package io.github.invince.taskengine.monitor.local;

import io.github.invince.taskengine.spi.MonitorBackendOps;
import io.github.invince.taskengine.spi.MonitorEvent;
import io.github.invince.taskengine.spi.MonitorQuery;
import io.github.invince.taskengine.spi.MonitorSnapshot;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory {@link MonitorBackendOps}: dedupes on
 * {@code (queue,taskId,attempt,kind)}, keeps insertion order, newest-first
 * on read. Bounded by {@code maxEvents} (oldest evicted) so a long-running
 * local/test engine cannot grow without limit. Lost on process exit —
 * that is the point of the local variant; use JDBC for durability.
 */
public final class InMemoryMonitorBackendOps implements MonitorBackendOps {

    private final int maxEvents;
    private final List<MonitorEvent> events = new ArrayList<>();
    private final Map<String, Boolean> seen = new ConcurrentHashMap<>();

    public InMemoryMonitorBackendOps() { this(100_000); }

    public InMemoryMonitorBackendOps(int maxEvents) {
        if (maxEvents <= 0) throw new IllegalArgumentException("maxEvents must be > 0");
        this.maxEvents = maxEvents;
    }

    static String dedupeKey(MonitorEvent e) {
        return e.queue() + "|" + e.taskId() + "|" + e.attempt() + "|" + e.kind().name();
    }

    @Override
    public void record(MonitorEvent event) {
        if (seen.putIfAbsent(dedupeKey(event), Boolean.TRUE) != null) return;
        synchronized (events) {
            events.add(event);
            while (events.size() > maxEvents) {
                MonitorEvent evicted = events.remove(0);
                seen.remove(dedupeKey(evicted));
            }
        }
    }

    @Override
    public List<MonitorEvent> list(MonitorQuery query) {
        List<MonitorEvent> out = new ArrayList<>();
        synchronized (events) {
            for (MonitorEvent e : events) {
                if (query.queue() != null && !query.queue().equals(e.queue())) continue;
                if (query.typeId() != null && !query.typeId().equals(e.typeId())) continue;
                if (query.kind() != null && query.kind() != e.kind()) continue;
                if (query.since() != null && e.occurredAt().isBefore(query.since())) continue;
                out.add(e);
            }
        }
        out.sort(Comparator.comparing(MonitorEvent::occurredAt).reversed());
        return out.size() <= query.limit() ? out : new ArrayList<>(out.subList(0, query.limit()));
    }

    @Override
    public MonitorSnapshot snapshot(String queue, Instant since) {
        Map<String, Long> counts = new HashMap<>();
        long terminal = 0, error = 0, totalNanos = 0, maxNanos = 0, timed = 0;
        synchronized (events) {
            for (MonitorEvent e : events) {
                if (!queue.equals(e.queue())) continue;
                if (since != null && e.occurredAt().isBefore(since)) continue;
                counts.merge(MonitorSnapshot.key(e.typeId(), e.kind()), 1L, Long::sum);
                if (e.kind().terminal()) {
                    terminal++;
                    if (e.durationNanos() >= 0) { totalNanos += e.durationNanos(); maxNanos = Math.max(maxNanos, e.durationNanos()); timed++; }
                }
                if (e.errorType() != null && e.kind().terminal()) error++;
            }
        }
        return new MonitorSnapshot(queue, since, counts, terminal, timed == 0 ? 0 : totalNanos / timed, maxNanos, error);
    }

    @Override
    public long purge(String queue, Instant before) {
        long removed = 0;
        synchronized (events) {
            var it = events.iterator();
            while (it.hasNext()) {
                MonitorEvent e = it.next();
                if (queue.equals(e.queue()) && e.occurredAt().isBefore(before)) {
                    it.remove(); seen.remove(dedupeKey(e)); removed++;
                }
            }
        }
        return removed;
    }

    @Override public void close() {}
}
