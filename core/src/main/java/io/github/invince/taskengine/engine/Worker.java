package io.github.invince.taskengine.engine;

import io.github.invince.taskengine.model.OutboxEntry;
import lombok.extern.slf4j.Slf4j;
import io.github.invince.taskengine.model.RetryPolicy;

import io.github.invince.taskengine.model.ClaimRequest;
import io.github.invince.taskengine.spi.Completion;
import io.github.invince.taskengine.model.Delivery;
import io.github.invince.taskengine.api.FatalTaskException;
import io.github.invince.taskengine.spi.ForkLedger;
import io.github.invince.taskengine.api.RetryableTaskException;
import io.github.invince.taskengine.api.TaskCancelledException;
import io.github.invince.taskengine.model.TaskError;
import io.github.invince.taskengine.api.TaskHandler;
import io.github.invince.taskengine.model.TaskState;
import io.github.invince.taskengine.api.TaskTimeoutException;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.model.WorkerKind;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import io.github.invince.taskengine.lifecycle.TaskOutcome;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

/**
 * One worker slot's unified loop. PERMANENT and ONESHOT share this skeleton;
 * they differ only in shouldContinue() (see docs/01 §5.1, FAQ Q99/Q101).
 */
@Slf4j
final class Worker {

    private final EngineImpl engine;
    private final String consumerId;
    private final WorkerKind kind;
    private final WorkerSupervisor supervisor;

    Worker(EngineImpl engine, String consumerId, WorkerKind kind, WorkerSupervisor supervisor) {
        this.engine = engine;
        this.consumerId = consumerId;
        this.kind = kind;
        this.supervisor = supervisor;
    }

    void run() {
        WorkerSupervisor.ExitReason reason = WorkerSupervisor.ExitReason.NORMAL;
        try {
            do {
                if (engine.isPaused()) {
                    parkBriefly();
                    continue;
                }
                Delivery delivery;
                try {
                    delivery = engine.broker().claim(new ClaimRequest(
                            engine.config().queue(), consumerId,
                            engine.config().claimTimeout(), null));
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    reason = supervisor.isStopping() ? WorkerSupervisor.ExitReason.RETIRED
                            : WorkerSupervisor.ExitReason.CRASHED;
                    break;
                } catch (RuntimeException e) {
                    // Transient backend errors (e.g. Redis disconnects) must not kill the slot.
                    log.warn("claim failed, backing off (consumer={})", consumerId, e);
                    try { Thread.sleep(50); } catch (InterruptedException ie) { Thread.currentThread().interrupt(); break; }
                    continue;
                }
                if (delivery != null) {
                    engine.registerInFlight(delivery);
                    try {
                        processOne(delivery);
                    } finally {
                        engine.unregisterInFlight(delivery);
                        supervisor.checkQuiescence();
                    }
                }
            } while (shouldContinue());
            if (supervisor.isStopping() || supervisor.isRetiring()) {
                reason = WorkerSupervisor.ExitReason.RETIRED;
            }
        } catch (Throwable t) {
            reason = WorkerSupervisor.ExitReason.CRASHED;
            log.error("worker loop crashed consumer={}", consumerId, t);
        } finally {
            supervisor.onWorkerExit(consumerId, reason);
        }
    }

    private boolean shouldContinue() {
        return switch (kind) {
            // A per-slot GRACEFUL stop (scale-down) must let the in-flight
            // delivery finish: exiting at the loop boundary, never by
            // interrupting Redis I/O mid-command (that strands the delivery
            // in the PEL until the visibility timeout).
            case PERMANENT -> !supervisor.isRetiring() && !supervisor.isStopping()
                    && !supervisor.isStoppingConsumer(consumerId);
            case ONESHOT -> false;
        };
    }

    private void parkBriefly() {
        try { Thread.sleep(50); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }

    @SuppressWarnings("unchecked")
    private void processOne(Delivery delivery) {
        ForkLedger ledger = engine.ledger();
        ForkLedger.StartDecision decision = ledger.onStart(delivery);
        if (decision != ForkLedger.StartDecision.PROCEED) {
            engine.broker().discard(delivery);
            return;
        }
        engine.broker().renew(delivery);

        TaskType<Object, Object> type;
        try {
            type = (TaskType<Object, Object>) engine.registry().get(delivery.envelope().typeId());
        } catch (RuntimeException unknown) {
            failDelivery(delivery, unknown, null, List.of());
            return;
        }

        TaskContextImpl ctx = new TaskContextImpl(engine, delivery);
        LifecycleChain chain = engine.lifecycleChain();
        List<TaskLifecycle> typeHooks = type.lifecycle();
        Completion completion = null;
        TaskOutcome outcome = null;
        boolean executed = false;
        try {
            chain.beforeExecute(ctx, typeHooks);
            if (ctx.deadline().isPresent() && Instant.now().isAfter(ctx.deadline().get())) {
                throw new TaskTimeoutException("deadline passed before execution");
            }
            executed = true;
            Object result = ((TaskHandler<Object, Object>) type.handler())
                    .handle(delivery.envelope().payload(), ctx);
            checkResultSize(type, result);
            // Terminal hooks run before the apply so ctx.outbox() entries collected
            // by handler/hooks merge atomically into the succeed plan. If a cancel
            // wins the race the plan (and its outbox rows) is discarded.
            chain.onSuccess(ctx, result, typeHooks);
            completion = ledger.onSucceed(delivery, result, ctx.drainOutbox());
            if (completion.outcome() == Completion.Outcome.APPLIED) {
                outcome = new TaskOutcome(ctx.taskId(), ctx.typeId(), ctx.attempt(),
                        TaskState.SUCCEEDED, null, ctx.startedAt(), Instant.now());
            } else if (completion.outcome() == Completion.Outcome.CANCELLED) {
                chain.onCancelled(ctx, typeHooks);
                outcome = new TaskOutcome(ctx.taskId(), ctx.typeId(), ctx.attempt(),
                        TaskState.CANCELLED, null, ctx.startedAt(), Instant.now());
            }
        } catch (Throwable t) {
            boolean cancelled = ctx.cancellation().isCancelled()
                    || t instanceof TaskCancelledException;
            if (cancelled) {
                TaskError err = TaskError.of(t, false);
                ledger.onCancelTask(delivery.envelope().forkId(), delivery.envelope().taskId(), err);
                chain.onCancelled(ctx, typeHooks);
                completion = Completion.cancelled(delivery);
                outcome = new TaskOutcome(ctx.taskId(), ctx.typeId(), ctx.attempt(),
                        TaskState.CANCELLED, t, ctx.startedAt(), Instant.now());
            } else if (isRetryable(t) && hasAttemptsLeft(delivery)) {
                var policy = delivery.envelope().retryPolicy();
                Duration delay = backoff(policy, delivery.effectiveAttempt() + 1);
                TaskError err = TaskError.of(t, true);
                completion = ledger.onRetry(delivery, err, Instant.now().plus(delay));
                if (completion.outcome() == Completion.Outcome.APPLIED) {
                    chain.onRetry(ctx, t, delivery.effectiveAttempt() + 1, typeHooks);
                    outcome = new TaskOutcome(ctx.taskId(), ctx.typeId(), ctx.attempt(),
                            TaskState.READY, t, ctx.startedAt(), Instant.now());
                } else if (completion.outcome() == Completion.Outcome.CANCELLED) {
                    chain.onCancelled(ctx, typeHooks);
                    outcome = new TaskOutcome(ctx.taskId(), ctx.typeId(), ctx.attempt(),
                            TaskState.CANCELLED, t, ctx.startedAt(), Instant.now());
                }
            } else {
                completion = failDelivery(delivery, t, ctx, typeHooks);
                outcome = completion.outcome() == Completion.Outcome.CANCELLED
                        ? new TaskOutcome(ctx.taskId(), ctx.typeId(), ctx.attempt(), TaskState.CANCELLED, t, ctx.startedAt(), Instant.now())
                        : new TaskOutcome(ctx.taskId(), ctx.typeId(), ctx.attempt(), TaskState.DEAD_LETTERED, t, ctx.startedAt(), Instant.now());
            }
            if (t instanceof InterruptedException) Thread.currentThread().interrupt();
        } finally {
            if (executed || outcome != null) {
                if (outcome == null) {
                    outcome = new TaskOutcome(ctx.taskId(), ctx.typeId(), ctx.attempt(),
                            TaskState.FAILED, null, ctx.startedAt(), Instant.now());
                }
                chain.afterExecute(ctx, outcome, typeHooks);
            }
            ctx.unbind();
        }
        if (completion != null && completion.applied()) {
            engine.broker().complete(completion);
        } else {
            engine.broker().discard(delivery);
        }
    }

    private Completion failDelivery(Delivery delivery, Throwable t, TaskContextImpl ctx,
                                    List<TaskLifecycle> typeHooks) {
        TaskError err = TaskError.of(t, false);
        List<OutboxEntry> entries = List.of();
        if (ctx != null) {
            engine.lifecycleChain().onFailure(ctx, t, typeHooks);
            entries = ctx.drainOutbox();
        }
        Completion c = engine.ledger().onFail(delivery, err, entries);
        if (c.outcome() == Completion.Outcome.CANCELLED && ctx != null) {
            engine.lifecycleChain().onCancelled(ctx, typeHooks);
        }
        return c;
    }

    private boolean isRetryable(Throwable t) {
        return t instanceof RetryableTaskException
                || t instanceof TaskTimeoutException
                || !(t instanceof FatalTaskException) && !(t instanceof Error);
    }

    private boolean hasAttemptsLeft(Delivery delivery) {
        var policy = delivery.envelope().retryPolicy();
        return policy != null && delivery.effectiveAttempt() < policy.maxAttempts();
    }

    private Duration backoff(RetryPolicy policy, int nextAttempt) {
        Duration base = policy.delayForAttempt(nextAttempt);
        if (base.isZero()) return Duration.ZERO;
        long jitter = ThreadLocalRandom.current().nextLong(0, Math.max(1, base.toMillis() / 5));
        return base.plusMillis(jitter);
    }

    private void checkResultSize(TaskType<?, ?> type, Object result) {
        // Applies to local direct payloads too (encode = size estimate there);
        // an oversized result must fail fatal before onSucceed (docs/08 §5.3).
        if (result == null) return;
        @SuppressWarnings({"unchecked", "rawtypes"}) byte[] encoded =
                engine.codec().encode(result, (Class) type.resultType());
        if (encoded.length > engine.config().maxResultBytes()) {
            throw new FatalTaskException("result exceeds maxResultBytes: " + encoded.length);
        }
    }
}
