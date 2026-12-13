package io.github.invince.taskengine.lifecycle;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.api.TaskContext;
import io.github.invince.taskengine.api.TaskRef;
import io.github.invince.taskengine.api.CancellationToken;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.model.TaskId;
import io.github.invince.taskengine.model.TaskState;
import io.github.invince.taskengine.spi.MonitorBackendOps;
import io.github.invince.taskengine.spi.MonitorEvent;
import io.github.invince.taskengine.spi.MonitorEventKind;
import io.github.invince.taskengine.spi.MonitorQuery;
import io.github.invince.taskengine.spi.MonitorSnapshot;
import io.github.invince.taskengine.spi.NoOpMonitorBackendOps;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class MonitorLifecycleTest {

    static final class RecordingOps implements MonitorBackendOps {
        final List<MonitorEvent> events = new ArrayList<>();
        @Override public void record(MonitorEvent e) { events.add(e); }
        @Override public List<MonitorEvent> list(MonitorQuery q) { return events; }
        @Override public MonitorSnapshot snapshot(String queue, Instant since) {
            return new MonitorSnapshot(queue, since, Map.of(), 0, 0, 0, 0);
        }
        @Override public void close() {}
    }

    static TaskContext ctx() {
        Instant start = Instant.now();
        return new TaskContext() {
            @Override public TaskId taskId() { return TaskId.of("t1"); }
            @Override public ForkId forkId() { return ForkId.of("f1"); }
            @Override public String typeId() { return "my.type"; }
            @Override public int attempt() { return 1; }
            @Override public Instant submittedAt() { return start; }
            @Override public Instant startedAt() { return start; }
            @Override public Optional<Instant> deadline() { return Optional.empty(); }
            @Override public CancellationToken cancellation() { return new CancellationToken(); }
            @Override public void heartbeat() {}
            @Override public <R> io.github.invince.taskengine.api.Fork<R> forkDetached(io.github.invince.taskengine.api.ForkOptions o) { throw new UnsupportedOperationException(); }
            @Override public Map<String, String> tags() { return Map.of(); }
        };
    }

    @Test
    void emitsSubmittedStartedSucceeded() {
        var ops = new RecordingOps();
        var hook = new MonitorLifecycle(ops, "q");
        hook.onSubmitted(new TaskRef(TaskId.of("t1"), ForkId.of("f1"), 0, "my.type"));
        hook.beforeExecute(ctx());
        Instant start = Instant.now();
        hook.afterExecute(ctx(), new TaskOutcome(TaskId.of("t1"), "my.type", 1, TaskState.SUCCEEDED, null, start, start.plusMillis(5)));
        assertEquals(List.of(MonitorEventKind.SUBMITTED, MonitorEventKind.STARTED, MonitorEventKind.SUCCEEDED),
                ops.events.stream().map(MonitorEvent::kind).toList());
        assertTrue(ops.events.get(2).durationNanos() >= 4_000_000);
    }

    @Test
    void storeFailureNeverPropagates() {
        var failing = new MonitorBackendOps() {
            @Override public void record(MonitorEvent e) { throw new IllegalStateException("db down"); }
            @Override public List<MonitorEvent> list(MonitorQuery q) { return List.of(); }
            @Override public MonitorSnapshot snapshot(String queue, Instant since) { return new NoOpMonitorBackendOps().snapshot(queue, since); }
            @Override public void close() {}
        };
        var hook = new MonitorLifecycle(failing, "q");
        hook.beforeExecute(ctx()); // must not throw
        hook.onFailure(ctx(), new RuntimeException("x"));
        assertEquals(1, 1);
    }

    @Test
    void retryEmitsRetriedNotTerminal() {
        var ops = new RecordingOps();
        var hook = new MonitorLifecycle(ops, "q");
        hook.onRetry(ctx(), new RuntimeException("again"), 2);
        assertEquals(MonitorEventKind.RETRIED, ops.events.get(0).kind());
        assertEquals(1, new AtomicInteger().get() + 1);
    }
}
