package io.github.invince.taskengine.engine;

import io.github.invince.taskengine.api.CancellationToken;
import io.github.invince.taskengine.api.Fork;
import io.github.invince.taskengine.api.ForkOptions;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.github.invince.taskengine.model.TaskId;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.api.TaskContext;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import io.github.invince.taskengine.lifecycle.TaskOutcome;
import io.github.invince.taskengine.model.TaskState;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class LifecycleChainTest {

    private final TaskContext ctx = new TaskContext() {
        @Override public TaskId taskId() { return TaskId.of("t"); }
        @Override public ForkId forkId() { return ForkId.of("f"); }
        @Override public String typeId() { return "demo.x"; }
        @Override public int attempt() { return 1; }
        @Override public Instant submittedAt() { return Instant.now(); }
        @Override public Instant startedAt() { return Instant.now(); }
        @Override public Optional<Instant> deadline() { return Optional.empty(); }
        @Override public CancellationToken cancellation() {
            return new CancellationToken();
        }
        @Override public void heartbeat() {}
        @Override public <R> Fork<R> forkDetached(
                ForkOptions options) { throw new UnsupportedOperationException(); }
        @Override public Map<String, String> tags() { return Map.of(); }
    };

    private TaskLifecycle recording(String name, List<String> order) {
        return new TaskLifecycle() {
            @Override public void beforeExecute(TaskContext c) { order.add(name + ":before"); }
            @Override public void onSuccess(TaskContext c, Object r) { order.add(name + ":success"); }
            @Override public void afterExecute(TaskContext c, TaskOutcome o) { order.add(name + ":after"); }
        };
    }

    @Test
    void forwardHooksEngineFirstAfterUnwindsTypeFirst() {
        List<String> order = new ArrayList<>();
        var chain = new LifecycleChain(List.of(recording("engine", order)));
        var type = List.of(recording("type", order));
        chain.beforeExecute(ctx, type);
        chain.onSuccess(ctx, "r", type);
        chain.afterExecute(ctx, new TaskOutcome(TaskId.of("t"), "demo.x", 1,
                TaskState.SUCCEEDED, null, Instant.now(), Instant.now()), type);
        assertEquals(List.of("engine:before", "type:before", "engine:success", "type:success",
                "type:after", "engine:after"), order);
    }

    @Test
    void terminalHookFailureIsIsolated() {
        AtomicInteger calls = new AtomicInteger();
        TaskLifecycle bad = new TaskLifecycle() {
            @Override public void onSuccess(TaskContext c, Object r) { throw new RuntimeException("boom"); }
        };
        TaskLifecycle good = new TaskLifecycle() {
            @Override public void onSuccess(TaskContext c, Object r) { calls.incrementAndGet(); }
        };
        var chain = new LifecycleChain(List.of(bad, good));
        assertDoesNotThrow(() -> chain.onSuccess(ctx, "r", List.of()));
        assertEquals(1, calls.get());
    }

    @Test
    void beforeExecuteFailurePropagates() {
        TaskLifecycle bad = new TaskLifecycle() {
            @Override public void beforeExecute(TaskContext c) { throw new IllegalStateException("nope"); }
        };
        var chain = new LifecycleChain(List.of(bad));
        assertThrows(IllegalStateException.class, () -> chain.beforeExecute(ctx, List.of()));
    }
}
