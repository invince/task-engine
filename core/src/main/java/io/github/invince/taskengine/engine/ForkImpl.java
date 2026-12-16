package io.github.invince.taskengine.engine;

import io.github.invince.taskengine.api.TaskCancelledException;
import io.github.invince.taskengine.model.ResultMode;
import io.github.invince.taskengine.model.RouteDecision;
import io.github.invince.taskengine.spi.EncodedResult;
import io.github.invince.taskengine.api.Fork;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.model.ForkSnapshot;
import io.github.invince.taskengine.model.ForkSpec;
import io.github.invince.taskengine.model.ForkState;
import io.github.invince.taskengine.api.ForkStatus;
import io.github.invince.taskengine.api.JoinOptions;
import io.github.invince.taskengine.api.JoinResult;
import io.github.invince.taskengine.model.JoinState;
import io.github.invince.taskengine.model.TaskError;
import io.github.invince.taskengine.api.TaskFailure;
import io.github.invince.taskengine.api.TaskHandle;
import io.github.invince.taskengine.model.TaskId;
import io.github.invince.taskengine.api.TaskOptions;
import io.github.invince.taskengine.model.TaskRecord;
import io.github.invince.taskengine.api.TaskRef;
import io.github.invince.taskengine.api.TaskResult;
import io.github.invince.taskengine.model.TaskState;
import io.github.invince.taskengine.api.TaskType;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

final class ForkImpl<R> implements Fork<R> {
    private final EngineImpl engine;
    private final ForkOptions options;
    private final ForkId forkId;
    private final ForkSpec spec;
    private volatile boolean created;

    ForkImpl(EngineImpl engine, ForkOptions options) {
        this.engine = engine;
        this.options = options;
        this.forkId = options.forkId() != null ? options.forkId() : ForkId.random();
        Duration retention = options.retention() != null ? options.retention() : engine.config().defaultForkRetention();
        int maxTasks = options.maxTasks() > 0 ? options.maxTasks() : 100_000;
        this.spec = new ForkSpec(forkId, options.name(), options.resultMode(), retention, maxTasks, options.tags());
    }

    @Override public ForkId id() { return forkId; }

    private void ensureCreated() {
        if (!created) {
            engine.ledger().createOrGet(forkId, spec);
            created = true;
        }
    }

    @Override
    public <I, O extends R> TaskRef submit(TaskType<I, O> type, I input) {
        return submit(type, input, TaskOptions.defaults());
    }

    @Override
    public <I, O extends R> TaskRef submit(TaskType<I, O> type, I input, TaskOptions opts) {
        return submitInternal(type, input, opts, null);
    }

    /** Routed submit used by RoutedEngine: the decision is stamped into the envelope and the TaskRef. */
    public <I, O extends R> TaskRef submitWithRoute(TaskType<I, O> type, I input, TaskOptions opts,
                                                    RouteDecision route) {
        return submitInternal(type, input, opts, route);
    }

    @SuppressWarnings("unchecked")
    private <I, O extends R> TaskRef submitInternal(TaskType<I, O> type, I input, TaskOptions opts,
                                                    RouteDecision route) {
        engine.registry().get(type.id());
        // Size check applies to every backend, including local direct payloads:
        // for the local codec encode() is a serialization-length estimate
        // (non-serializable payloads estimate as 1 byte and pass).
        byte[] encoded = engine.codec().encode(input, type.inputType());
        if (encoded.length > engine.config().maxPayloadBytes()) {
            throw new IllegalArgumentException("payload exceeds maxPayloadBytes: " + encoded.length);
        }
        ensureCreated();
        var envelope = engine.buildEnvelope(TaskId.random(), this, type, input, opts, route);
        var outcome = engine.ledger().onSubmit(forkId, envelope);
        engine.onTaskSubmitted();
        var ref = new TaskRef(outcome.taskId(), forkId, outcome.sequence(), type.id(), route);
        engine.lifecycleChain().onSubmitted(ref, type.lifecycle());
        return ref;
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
    public void seal() {
        ensureCreated();
        engine.ledger().seal(forkId);
    }

    @Override
    public JoinResult<R> join(Duration timeout) {
        return join(timeout, JoinOptions.defaults());
    }

    @Override
    @SuppressWarnings("unchecked")
    public JoinResult<R> join(Duration timeout, JoinOptions opts) {
        long started = System.nanoTime();
        if (opts.autoSeal()) seal();
        ensureCreated();
        long deadline = started + timeout.toNanos();
        // Subscribe BEFORE the first snapshot (no lost wake-up: a settle
        // between snapshot and wait still leaves a permit). The wait is
        // always capped at joinPollInterval, so a backend whose SignalBus is
        // the no-op default keeps the documented poll fallback.
        java.util.concurrent.Semaphore wakeup = new java.util.concurrent.Semaphore(0);
        try (io.github.invince.taskengine.model.Subscription sub =
                     engine.ledger().subscribe(forkId, wakeup::release)) {
            while (true) {
                // Poll head fields only (forkOnly projection): a full snapshot
                // re-reads every task record per poll, which at 5-10ms intervals
                // on large forks saturates the backend and starves workers.
                // The full snapshot is read once, only when returning.
                ForkSnapshot snap = engine.ledger().snapshot(forkId,
                        io.github.invince.taskengine.model.SnapshotProjection.forkOnly());
                boolean terminal = snap.state() == ForkState.DONE || snap.state() == ForkState.CANCELLED
                        || snap.state() == ForkState.EXPIRED;
                boolean failFast = opts.failureMode() == JoinOptions.FailureMode.FAIL_FAST && snap.failed() > 0;
                if (terminal || failFast) {
                    JoinState state = switch (snap.state()) {
                        case DONE -> snap.failed() > 0 || snap.cancelled() > 0
                                ? JoinState.COMPLETED_WITH_FAILURES : JoinState.COMPLETED;
                        case CANCELLED -> JoinState.CANCELLED;
                        case EXPIRED -> JoinState.EXPIRED;
                        default -> JoinState.COMPLETED_WITH_FAILURES;
                    };
                    return buildResult(engine.ledger().snapshot(forkId), state,
                            Duration.ofNanos(System.nanoTime() - started));
                }
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    return buildResult(engine.ledger().snapshot(forkId), JoinState.TIMED_OUT,
                            Duration.ofNanos(System.nanoTime() - started));
                }
                try {
                    wakeup.tryAcquire(Math.min(remaining, engine.config().joinPollInterval().toNanos()),
                            java.util.concurrent.TimeUnit.NANOSECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return buildResult(engine.ledger().snapshot(forkId), JoinState.TIMED_OUT,
                            Duration.ofNanos(System.nanoTime() - started));
                }
            }
        }
    }

    private JoinResult<R> buildResult(ForkSnapshot snap, JoinState state, Duration elapsed) {
        Map<TaskId, TaskRecord> tasks = snap.tasks();
        List<EncodedResult> stored = options.resultMode() == ResultMode.NONE
                ? List.of() : engine.ledger().results(forkId, 0, Integer.MAX_VALUE);
        List<TaskResult<R>> results = new ArrayList<>();
        for (EncodedResult er : stored) {
            TaskRecord rec = tasks.get(er.taskId());
            if (rec == null || rec.state() != TaskState.SUCCEEDED) continue;
            results.add(new TaskResult<>(er.taskId(), er.typeId(), er.sequence(), rec.attempt(),
                    (R) er.value(), rec.startedAt(), rec.finishedAt()));
        }
        results.sort(Comparator.comparingLong(TaskResult::sequence));
        List<TaskFailure> failures = new ArrayList<>();
        List<TaskId> cancelled = new ArrayList<>();
        for (TaskRecord rec : tasks.values()) {
            if (rec.state() == TaskState.FAILED || rec.state() == TaskState.DEAD_LETTERED) {
                failures.add(new TaskFailure(rec.taskId(), rec.typeId(), rec.attempt(),
                        rec.state(), rec.error(), rec.finishedAt()));
            } else if (rec.state() == TaskState.CANCELLED) {
                cancelled.add(rec.taskId());
            }
        }
        return new JoinResult<>(forkId, state, results, failures, cancelled, snap.pending(), elapsed);
    }

    @Override
    public ForkStatus status() {
        ForkSnapshot snap = engine.ledger().snapshot(forkId);
        return new ForkStatus(forkId, snap.state(), snap.submitted(), snap.pending(),
                snap.succeeded(), snap.failed(), snap.cancelled(), snap.links());
    }

    @Override
    public void cancel() {
        ensureCreated();
        engine.ledger().cancel(forkId, new TaskError("CANCELLED", TaskCancelledName(), "fork cancelled", false, null));
        engine.signalForkCancellation(forkId);
    }

    private static String TaskCancelledName() {
        return TaskCancelledException.class.getName();
    }

    @Override
    public void close() { seal(); }

    private void sleepQuietly(Duration d) {
        try { Thread.sleep(Math.max(1, d.toMillis())); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
