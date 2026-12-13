package io.github.invince.taskengine.lifecycle;

import io.github.invince.taskengine.api.TaskContext;
import io.github.invince.taskengine.api.TaskRef;
import io.github.invince.taskengine.model.TaskState;
import io.github.invince.taskengine.spi.MonitorBackendOps;
import io.github.invince.taskengine.spi.MonitorEvent;
import io.github.invince.taskengine.spi.MonitorEventKind;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import lombok.extern.slf4j.Slf4j;

/**
 * Engine-level {@link TaskLifecycle} that forwards every hook to a
 * {@link MonitorBackendOps} store — the v1 "monitor" behaviour, rebuilt on
 * the lifecycle extension point instead of a static singleton.
 *
 * <p>Register as an engine hook (consumer and/or producer side):
 * <pre>{@code
 * TaskEngines.of(backend, config, registry, codec,
 *         List.of(new MonitorLifecycle(new JdbcMonitorBackendOps(ds), config.queue())));
 * }</pre>
 *
 * <p>Failure policy: {@code record} exceptions are caught and logged here
 * (in addition to {@code LifecycleChain} isolation) so a monitoring outage
 * can never fail, retry or lose a task. Terminal events are emitted from
 * {@link #afterExecute} (single place, has start/finish times) rather than
 * duplicated across onSuccess/onFailure; RETRIED is emitted from
 * {@link #onRetry} because afterExecute's RETRY_SCHEDULED also maps there —
 * dedupe on {@code (queue,task,attempt,kind)} makes any overlap harmless.
 * Note the task-state→kind mapping: a FAILED outcome that exhausted retries
 * is recorded as DEAD_LETTERED via {@link #onFailure} having already run;
 * afterExecute only emits SUCCEEDED/CANCELLED/FAILED-as-observed.
 */
@Slf4j
public final class MonitorLifecycle implements TaskLifecycle {

    private final MonitorBackendOps ops;
    private final String queue;

    public MonitorLifecycle(MonitorBackendOps ops, String queue) {
        this.ops = Objects.requireNonNull(ops, "ops");
        this.queue = Objects.requireNonNull(queue, "queue");
    }

    public MonitorBackendOps ops() { return ops; }

    private void emit(MonitorEvent e) {
        try {
            ops.record(e);
        } catch (Throwable t) {
            log.warn("monitor record failed kind={} task={}", e.kind(), e.taskId(), t);
        }
    }

    @Override
    public void onSubmitted(TaskRef ref) {
        emit(MonitorEvent.of(queue, ref.taskId().value(),
                ref.forkId() == null ? null : ref.forkId().value(),
                ref.typeId(), 0, MonitorEventKind.SUBMITTED, null, Instant.now(), null, -1));
    }

    @Override
    public void beforeExecute(TaskContext ctx) {
        emit(MonitorEvent.of(queue, ctx.taskId().value(), ctx.forkId().value(),
                ctx.typeId(), ctx.attempt(), MonitorEventKind.STARTED, null,
                Instant.now(), ctx.startedAt(), -1));
    }

    @Override
    public void onRetry(TaskContext ctx, Throwable error, int nextAttempt) {
        emit(MonitorEvent.of(queue, ctx.taskId().value(), ctx.forkId().value(),
                ctx.typeId(), ctx.attempt(), MonitorEventKind.RETRIED, error,
                Instant.now(), ctx.startedAt(),
                Duration.between(ctx.startedAt(), Instant.now()).toNanos()));
    }

    @Override
    public void onFailure(TaskContext ctx, Throwable error) {
        // Terminal failure (dead-lettered by the ledger). afterExecute will
        // also see FAILED/DEAD_LETTERED; emit here once with the error, and
        // let afterExecute's dedupe-keyed SUCCEEDED/CANCELLED paths do theirs.
        emit(MonitorEvent.of(queue, ctx.taskId().value(), ctx.forkId().value(),
                ctx.typeId(), ctx.attempt(), MonitorEventKind.DEAD_LETTERED, error,
                Instant.now(), ctx.startedAt(),
                Duration.between(ctx.startedAt(), Instant.now()).toNanos()));
    }

    @Override
    public void afterExecute(TaskContext ctx, TaskOutcome outcome) {
        MonitorEventKind kind = switch (outcome.state()) {
            case SUCCEEDED -> MonitorEventKind.SUCCEEDED;
            case CANCELLED -> MonitorEventKind.CANCELLED;
            case FAILED -> MonitorEventKind.FAILED;
            // RETRY_SCHEDULED already emitted by onRetry; DEAD_LETTERED by onFailure.
            // Re-emitting is deduped, but skip to avoid masking a missing onFailure.
            default -> null;
        };
        if (kind == null) return;
        long nanos = (outcome.startedAt() == null || outcome.finishedAt() == null) ? -1
                : Duration.between(outcome.startedAt(), outcome.finishedAt()).toNanos();
        emit(MonitorEvent.of(queue, outcome.taskId().value(), ctx.forkId().value(),
                outcome.typeId(), outcome.attempt(), kind, outcome.error(),
                outcome.finishedAt() == null ? Instant.now() : outcome.finishedAt(),
                outcome.startedAt(), nanos));
    }
}
