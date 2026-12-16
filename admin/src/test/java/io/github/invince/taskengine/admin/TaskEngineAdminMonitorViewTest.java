package io.github.invince.taskengine.admin;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.EngineManager;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.FatalTaskException;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.HandlerRegistry;
import io.github.invince.taskengine.api.RetryableTaskException;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.model.Role;
import io.github.invince.taskengine.model.RetryPolicy;
import io.github.invince.taskengine.model.SpawnMode;
import io.github.invince.taskengine.spi.MonitorBackendOps;
import io.github.invince.taskengine.spi.MonitorEvent;
import io.github.invince.taskengine.spi.MonitorEventKind;
import io.github.invince.taskengine.spi.MonitorQuery;
import io.github.invince.taskengine.spi.MonitorSnapshot;
import io.github.invince.taskengine.task.local.LocalTaskEngines;
import io.github.invince.taskengine.worker.local.LocalWorkerBackendOps;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/**
 * Read-only monitor view on the admin endpoint (docs/14 §6): snapshot + events
 * with filtering, limit clamping/truncation flag, summary format, NoOp
 * reporting, and error handling.
 */
class TaskEngineAdminMonitorViewTest {

    private EngineManager manager;

    @AfterEach void tearDown() { if (manager != null) manager.close(); }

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

    /** Minimal in-memory monitor store: newest first, same contract as the real ones. */
    static final class ListMonitorOps implements MonitorBackendOps {
        final List<MonitorEvent> events = new CopyOnWriteArrayList<>();

        @Override public void record(MonitorEvent e) { events.add(0, e); }

        @Override public List<MonitorEvent> list(MonitorQuery q) {
            return events.stream()
                    .filter(e -> q.typeId() == null || q.typeId().equals(e.typeId()))
                    .filter(e -> q.kind() == null || q.kind() == e.kind())
                    .filter(e -> q.since() == null || !e.occurredAt().isBefore(q.since()))
                    .limit(q.limit())
                    .toList();
        }

        @Override public MonitorSnapshot snapshot(String queue, Instant since) {
            var counts = new LinkedHashMap<String, Long>();
            long terminal = 0, errors = 0, max = 0, sum = 0, timed = 0;
            for (var e : events) {
                if (e.occurredAt().isBefore(since)) continue;
                counts.merge(MonitorSnapshot.key(e.typeId(), e.kind()), 1L, Long::sum);
                if (e.kind().terminal()) {
                    terminal++;
                    if (e.durationNanos() >= 0) { sum += e.durationNanos(); max = Math.max(max, e.durationNanos()); timed++; }
                }
                if (e.errorType() != null) errors++;
            }
            return new MonitorSnapshot(queue, since, counts, terminal,
                    timed == 0 ? 0 : sum / timed, max, errors);
        }

        @Override public void close() {}
    }

    private TaskEngine engineWithMonitor(String queue, ListMonitorOps monitor) {
        var flakyAttempts = new AtomicInteger();
        TaskType<String, String> mixed = TaskType.of("admin.mon.mixed", String.class, String.class, (in, ctx) -> {
            if (in.startsWith("retry") && flakyAttempts.getAndIncrement() == 0) throw new RetryableTaskException("again");
            if (in.startsWith("fail")) throw new FatalTaskException("boom-mon");
            return in + "!";
        }).withRetry(RetryPolicy.fixed(3, Duration.ofMillis(10)));
        return LocalTaskEngines.local(config(queue), HandlerRegistry.of(mixed),
                new LocalWorkerBackendOps(), List.of(), monitor);
    }

    private void run(TaskEngine engine, String... inputs) {
        // Only the id/types are used at submit; the engine executes its own
        // registered handler instance for that id.
        TaskType<String, String> submitType = TaskType.of("admin.mon.mixed", String.class, String.class,
                (in, ctx) -> in);
        var fork = engine.fork(ForkOptions.defaults("mon-fork"));
        for (String in : inputs) fork.submit(submitType, in);
        fork.seal();
        fork.join(Duration.ofSeconds(15));
    }

    @Test
    void noMonitorWiredReportsZerosAndNoEvents() {
        var alerts = LocalTaskEngines.local(config("mon-none"),
                HandlerRegistry.of(TaskType.of("admin.mon.mixed", String.class, String.class, (in, ctx) -> in)));
        manager = EngineManager.builder().engine("alerts", alerts).build();
        manager.startAll();
        var report = new TaskEngineAdminEndpoint(manager).monitor("alerts", null, null, null, null, null);
        assertNotNull(report);
        assertFalse(report.monitorWired());
        assertEquals(0, report.events().size());
        assertEquals(0, report.snapshot().terminal());
        assertEquals(0, report.snapshot().counts().size());
    }

    @Test
    void monitorReportsSnapshotAndFiltersEvents() {
        var monitor = new ListMonitorOps();
        manager = EngineManager.builder().engine("alerts", engineWithMonitor("mon-view", monitor)).build();
        manager.startAll();
        run(manager.engine("alerts"), "ok-1", "retry-1", "fail-1");
        var endpoint = new TaskEngineAdminEndpoint(manager);

        var full = endpoint.monitor("alerts", null, null, null, null, null);
        assertTrue(full.monitorWired());
        assertEquals("mon-view", full.queue());
        assertTrue(full.events().size() >= 4, "events: " + full.events());
        assertTrue(full.snapshot().counts().stream()
                .anyMatch(c -> c.kind().equals("DEAD_LETTERED") && c.count() >= 1));
        assertTrue(full.snapshot().errors() >= 1);

        var onlyRetried = endpoint.monitor("alerts", null, "retried", null, null, null);
        assertTrue(onlyRetried.events().stream().allMatch(e -> e.kind().equals("RETRIED")));
        assertFalse(onlyRetried.events().isEmpty());

        var limited = endpoint.monitor("alerts", null, null, null, 1, null);
        assertEquals(1, limited.events().size());
        assertTrue(limited.eventsTruncated());

        var summary = endpoint.monitor("alerts", null, null, null, null, "summary");
        assertEquals(0, summary.events().size());
        assertFalse(summary.eventsTruncated());
        assertTrue(summary.snapshot().terminal() >= 2);
    }

    @Test
    void sinceFilterExcludesOldEvents() {
        var monitor = new ListMonitorOps();
        manager = EngineManager.builder().engine("alerts", engineWithMonitor("mon-since", monitor)).build();
        manager.startAll();
        run(manager.engine("alerts"), "ok-1");
        var report = new TaskEngineAdminEndpoint(manager)
                .monitor("alerts", Instant.now().plusSeconds(60).toString(), null, null, null, null);
        assertEquals(0, report.events().size(), "future since must exclude everything");
        assertEquals(0, report.snapshot().terminal());
    }

    @Test
    void unknownEngineReturnsNull() {
        manager = EngineManager.builder().engine("alerts", engineWithMonitor("mon-unknown", new ListMonitorOps())).build();
        manager.startAll();
        assertNull(new TaskEngineAdminEndpoint(manager).monitor("nope", null, null, null, null, null));
    }

    @Test
    void invalidKindAndSinceAreRejected() {
        manager = EngineManager.builder().engine("alerts", engineWithMonitor("mon-bad", new ListMonitorOps())).build();
        manager.startAll();
        var endpoint = new TaskEngineAdminEndpoint(manager);
        assertThrows(IllegalArgumentException.class, () -> endpoint.monitor("alerts", null, "nonsense", null, null, null));
        assertThrows(IllegalArgumentException.class, () -> endpoint.monitor("alerts", "not-a-time", null, null, null, null));
    }
}
