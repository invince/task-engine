package io.github.invince.taskengine.engine;

import io.github.invince.taskengine.model.OutboxEntry;
import java.util.Set;

import io.github.invince.taskengine.spi.Completion;
import io.github.invince.taskengine.spi.ConflictException;
import io.github.invince.taskengine.model.Delivery;
import io.github.invince.taskengine.spi.EncodedResult;
import io.github.invince.taskengine.model.Envelope;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.spi.ForkLedger;
import io.github.invince.taskengine.model.ForkSnapshot;
import io.github.invince.taskengine.model.ForkSpec;
import io.github.invince.taskengine.spi.SignalBus;
import io.github.invince.taskengine.model.SnapshotProjection;
import io.github.invince.taskengine.model.Subscription;
import io.github.invince.taskengine.spi.TaskBackendOps;
import io.github.invince.taskengine.model.TaskError;
import io.github.invince.taskengine.model.TaskId;
import io.github.invince.taskengine.model.TaskRecord;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Supplier;

/**
 * The one standard ForkLedger implementation every backend shares.
 * Each transition: projected snapshot -> LedgerPolicy plan -> atomic apply.
 */
final class StandardForkLedger implements ForkLedger {
    private static final int MAX_CONFLICT_RETRIES = 100;

    private final TaskBackendOps ops;
    private final SignalBus signals;
    private final LedgerPolicy policy = new LedgerPolicy();

    public StandardForkLedger(TaskBackendOps ops, SignalBus signals) {
        this.ops = ops;
        this.signals = signals;
    }

    @Override
    public void createOrGet(ForkId id, ForkSpec spec) {
        retryOnConflict(() -> {
            ForkSnapshot snap = ops.snapshot(id, SnapshotProjection.forkOnly());
            if (snap.version() > 0) return null;
            ops.apply(policy.planCreate(spec));
            return null;
        });
    }

    @Override
    public SubmitOutcome onSubmit(ForkId fork, Envelope envelope) {
        return retryOnConflict(() -> {
            SnapshotProjection projection = envelope.idempotencyKey() != null
                    ? new SnapshotProjection(Set.of(), Set.of(envelope.idempotencyKey()), false)
                    : SnapshotProjection.forkOnly();
            ForkSnapshot snap = ops.snapshot(fork, projection);
            if (envelope.idempotencyKey() != null) {
                TaskRecord existing = snap.byIdempotencyKey(envelope.idempotencyKey());
                if (existing != null) {
                    return new SubmitOutcome(existing.taskId(), existing.sequence(), true);
                }
            }
            var plan = policy.planSubmit(snap, envelope);
            ops.apply(plan);
            return new SubmitOutcome(envelope.taskId(), plan.sequence(), false);
        });
    }

    @Override
    public StartDecision onStart(Delivery delivery) {
        return retryOnConflict(() -> {
            ForkSnapshot snap = ops.snapshot(delivery.envelope().forkId(),
                    SnapshotProjection.task(delivery.envelope().taskId()));
            var outcome = policy.planStart(snap, delivery);
            if (outcome.plan() != null) ops.apply(outcome.plan());
            return switch (outcome.decision()) {
                case PROCEED -> StartDecision.PROCEED;
                case SKIP_TERMINAL -> StartDecision.SKIP_TERMINAL;
                case SKIP_STALE -> StartDecision.SKIP_STALE;
                case SKIP_CANCELLED -> StartDecision.SKIP_CANCELLED;
            };
        });
    }

    @Override
    public Completion onSucceed(Delivery delivery, Object result) {
        return onSucceed(delivery, result, List.of());
    }

    @Override
    public Completion onSucceed(Delivery delivery, Object result,
                                List<OutboxEntry> outbox) {
        return transition(delivery, () -> {
            ForkSnapshot snap = snapshotFor(delivery);
            return policy.planSucceed(snap, delivery, result, outbox);
        });
    }

    @Override
    public Completion onRetry(Delivery delivery, TaskError error, Instant dueAt) {
        return transition(delivery, () -> {
            ForkSnapshot snap = snapshotFor(delivery);
            return policy.planRetry(snap, delivery, error, dueAt);
        });
    }

    @Override
    public Completion onFail(Delivery delivery, TaskError error) {
        return onFail(delivery, error, List.of());
    }

    @Override
    public Completion onFail(Delivery delivery, TaskError error,
                             List<OutboxEntry> outbox) {
        return transition(delivery, () -> {
            ForkSnapshot snap = snapshotFor(delivery);
            return policy.planFail(snap, delivery, error, outbox);
        });
    }

    private Completion transition(Delivery delivery, Supplier<LedgerPolicy.Outcome> planner) {
        return retryOnConflict(() -> {
            LedgerPolicy.Outcome outcome = planner.get();
            if (outcome.plan() != null) ops.apply(outcome.plan());
            return switch (outcome.kind()) {
                case APPLIED -> Completion.applied(delivery);
                case STALE -> Completion.stale(delivery);
                case CANCELLED -> Completion.cancelled(delivery);
            };
        });
    }

    private ForkSnapshot snapshotFor(Delivery delivery) {
        return ops.snapshot(delivery.envelope().forkId(),
                SnapshotProjection.task(delivery.envelope().taskId()));
    }

    @Override
    public void onCancelTask(ForkId fork, TaskId task, TaskError reason) {
        retryOnConflict(() -> {
            ForkSnapshot snap = ops.snapshot(fork, SnapshotProjection.task(task));
            var outcome = policy.planCancelTask(snap, task, reason);
            if (outcome.plan() != null) ops.apply(outcome.plan());
            return null;
        });
    }

    @Override
    public boolean seal(ForkId fork) {
        return retryOnConflict(() -> {
            ForkSnapshot snap = ops.snapshot(fork, SnapshotProjection.forkOnly());
            var plan = policy.planSeal(snap);
            if (plan == null) return false;
            ops.apply(plan);
            return true;
        });
    }

    @Override
    public boolean cancel(ForkId fork, TaskError reason) {
        return retryOnConflict(() -> {
            ForkSnapshot snap = ops.snapshot(fork, SnapshotProjection.forkOnly());
            var plan = policy.planCancelFork(snap, reason);
            if (plan == null) return false;
            ops.apply(plan);
            return true;
        });
    }

    @Override
    public void link(ForkId parent, ForkId child) {
        throw new UnsupportedOperationException("structured link is an extension item");
    }

    @Override
    public ForkSnapshot snapshot(ForkId fork) {
        return ops.snapshot(fork);
    }

    @Override
    public ForkSnapshot snapshot(ForkId fork, io.github.invince.taskengine.model.SnapshotProjection projection) {
        return ops.snapshot(fork, projection);
    }

    @Override
    public List<EncodedResult> results(ForkId fork, long afterSequence, int limit) {
        return ops.results(fork, afterSequence, limit);
    }

    @Override
    public Subscription subscribe(ForkId fork, Runnable onSettled) {
        return signals.subscribe("fork:" + fork.value() + ":settled", event -> onSettled.run());
    }

    private <T> T retryOnConflict(Supplier<T> work) {
        ConflictException last = null;
        for (int attempt = 0; attempt < MAX_CONFLICT_RETRIES; attempt++) {
            try {
                return work.get();
            } catch (ConflictException e) {
                last = e;
                if (attempt == MAX_CONFLICT_RETRIES - 1) throw e;
                try {
                    long cap = Math.min(100L, 10L + attempt * 3L);
                    Thread.sleep(1L + ThreadLocalRandom.current().nextLong(1, cap));
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("interrupted during conflict retry", ie);
                }
            }
        }
        throw last;
    }
}
