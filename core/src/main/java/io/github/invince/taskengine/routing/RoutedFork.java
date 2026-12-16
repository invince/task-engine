package io.github.invince.taskengine.routing;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.Fork;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.ForkStatus;
import io.github.invince.taskengine.api.JoinOptions;
import io.github.invince.taskengine.api.JoinResult;
import io.github.invince.taskengine.api.TaskFailure;
import io.github.invince.taskengine.api.TaskHandle;
import io.github.invince.taskengine.api.TaskOptions;
import io.github.invince.taskengine.api.TaskRef;
import io.github.invince.taskengine.api.TaskResult;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.model.ForkState;
import io.github.invince.taskengine.model.JoinState;
import io.github.invince.taskengine.model.TaskId;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Aggregate fork across the engines of a {@link RoutedEngine}. A {@code Fork}
 * is bound to one engine's ledger, so this handle does not own a ledger of its
 * own: each submit is routed first and lands in a lazily created sub-fork on
 * the target engine (the route decision is persisted with the task, as for
 * {@code dispatch}/{@code call}).
 *
 * <p>{@link #join} waits for <em>every</em> sub-fork (so the merged result is
 * complete) and merges results/failures/cancelled in router-level submit
 * order. Merged state precedence: EXPIRED &gt; CANCELLED &gt; TIMED_OUT &gt;
 * COMPLETED_WITH_FAILURES &gt; COMPLETED. {@code JoinOptions.failureMode} is
 * passed to each sub-fork but does not shorten the aggregate wait.
 *
 * <p>There is no cross-engine atomicity: submits are separate per-engine
 * applies, so a crash mid-batch can leave already-submitted tasks running while
 * the rest is lost (same window as any multi-submit producer, bounded by
 * {@code TaskOptions.idempotencyKey}).
 *
 * <p>{@link #id()} is an aggregate handle id, not a ledger fork id; it appears
 * in no backend record.
 */
public final class RoutedFork<R> implements Fork<R> {
    private final RoutedEngine router;
    private final ForkOptions options;
    private final ForkId aggregateId = ForkId.random();
    private final int maxTasks;
    private final Map<TaskEngine, Fork<R>> subForks = new LinkedHashMap<>();
    private final List<TaskRef> submitted = new ArrayList<>();
    private boolean sealed;
    private boolean cancelled;

    RoutedFork(RoutedEngine router, ForkOptions options) {
        this.router = router;
        this.options = options;
        this.maxTasks = options.maxTasks() > 0 ? options.maxTasks() : 100_000;
    }

    @Override public ForkId id() { return aggregateId; }

    @Override
    public <I, O extends R> TaskRef submit(TaskType<I, O> type, I input) {
        return submit(type, input, TaskOptions.defaults());
    }

    @Override
    @SuppressWarnings("unchecked")
    public synchronized <I, O extends R> TaskRef submit(TaskType<I, O> type, I input, TaskOptions opts) {
        if (sealed) throw new IllegalStateException("routed fork " + aggregateId + " is sealed");
        if (submitted.size() >= maxTasks) {
            throw new IllegalStateException("routed fork " + aggregateId + " is full (maxTasks=" + maxTasks + ")");
        }
        var ev = router.evaluate(type, input, router.optionsOf(opts));
        Fork<R> sub = subForks.computeIfAbsent(ev.target(), engine -> engine.fork(subForkOptions(engine)));
        TaskRef ref = router.submit(ev, (Fork<O>) sub, type, input, router.optionsOf(opts));
        submitted.add(ref);
        return ref;
    }

    private ForkOptions subForkOptions(TaskEngine engine) {
        return ForkOptions.builder()
                .name(options.name() + ":" + engine.name())
                .resultMode(options.resultMode())
                .retention(options.retention())
                .tags(options.tags())
                .build();
    }

    @Override
    public <I, O extends R> TaskHandle<O> submitTracked(TaskType<I, O> type, I input) {
        throw new UnsupportedOperationException("PER_TASK subscribe side is deferred to a later version");
    }

    @Override
    public void link(Fork<?> child) {
        throw new UnsupportedOperationException("structured link is an extension item");
    }

    @Override
    public synchronized void seal() {
        if (sealed) return;
        sealed = true;
        for (Fork<R> sub : subForks.values()) sub.seal();
    }

    @Override
    public JoinResult<R> join(Duration timeout) {
        return join(timeout, JoinOptions.defaults());
    }

    @Override
    public JoinResult<R> join(Duration timeout, JoinOptions options) {
        Objects.requireNonNull(timeout, "timeout");
        JoinOptions opts = options == null ? JoinOptions.defaults() : options;
        long start = System.nanoTime();
        if (opts.autoSeal()) seal();
        long deadline = start + timeout.toNanos();
        List<Fork<R>> subs;
        synchronized (this) {
            subs = List.copyOf(subForks.values());
        }
        List<JoinResult<R>> parts = new ArrayList<>(subs.size());
        for (Fork<R> sub : subs) {
            long remaining = deadline - System.nanoTime();
            parts.add(sub.join(Duration.ofNanos(Math.max(0, remaining)), opts));
        }
        Map<String, Integer> order = orderIndex();
        Comparator<TaskId> byOrder = Comparator.comparingInt(
                id -> order.getOrDefault(id.value(), Integer.MAX_VALUE));
        List<TaskResult<R>> results = parts.stream().flatMap(p -> p.results().stream())
                .sorted(Comparator.comparingInt(r -> order.getOrDefault(r.taskId().value(), Integer.MAX_VALUE)))
                .toList();
        List<TaskFailure> failures = parts.stream().flatMap(p -> p.failures().stream())
                .sorted(Comparator.comparing(f -> f.taskId(), byOrder))
                .toList();
        List<TaskId> cancelledIds = parts.stream().flatMap(p -> p.cancelled().stream())
                .sorted(byOrder)
                .toList();
        long pending = parts.stream().mapToLong(JoinResult::pending).sum();
        JoinState state = mergeState(parts, failures);
        Duration elapsed = Duration.ofNanos(System.nanoTime() - start);
        if (state == JoinState.TIMED_OUT && opts.cancelOnTimeout()) cancel();
        return new JoinResult<>(aggregateId, state, results, failures, cancelledIds, pending, elapsed);
    }

    private Map<String, Integer> orderIndex() {
        synchronized (this) {
            Map<String, Integer> order = new HashMap<>();
            for (int i = 0; i < submitted.size(); i++) order.put(submitted.get(i).taskId().value(), i);
            return order;
        }
    }

    private static <R> JoinState mergeState(List<JoinResult<R>> parts, List<TaskFailure> failures) {
        if (parts.isEmpty()) return JoinState.COMPLETED;
        if (parts.stream().anyMatch(p -> p.state() == JoinState.EXPIRED)) return JoinState.EXPIRED;
        if (parts.stream().anyMatch(p -> p.state() == JoinState.CANCELLED)) return JoinState.CANCELLED;
        if (parts.stream().anyMatch(p -> p.state() == JoinState.TIMED_OUT)) return JoinState.TIMED_OUT;
        if (!failures.isEmpty() || parts.stream().anyMatch(p -> p.state() == JoinState.COMPLETED_WITH_FAILURES)) {
            return JoinState.COMPLETED_WITH_FAILURES;
        }
        return JoinState.COMPLETED;
    }

    @Override
    public synchronized ForkStatus status() {
        long submittedCount = 0, pending = 0, succeeded = 0, failed = 0, cancelledCount = 0;
        for (Fork<R> sub : subForks.values()) {
            ForkStatus s = sub.status();
            submittedCount += s.submitted();
            pending += s.pending();
            succeeded += s.succeeded();
            failed += s.failed();
            cancelledCount += s.cancelled();
        }
        ForkState state;
        if (cancelled) state = ForkState.CANCELLED;
        else if (!sealed) state = ForkState.OPEN;
        else if (pending > 0) state = ForkState.SEALED;
        else state = ForkState.DONE;
        return new ForkStatus(aggregateId, state, submittedCount, pending, succeeded, failed, cancelledCount, 0);
    }

    @Override
    public synchronized void cancel() {
        cancelled = true;
        for (Fork<R> sub : subForks.values()) sub.cancel();
    }

    @Override
    public void close() {
        seal();
    }

    synchronized int submittedCount() {
        return submitted.size();
    }
}
