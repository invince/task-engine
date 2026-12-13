package io.github.invince.taskengine.engine;

import io.github.invince.taskengine.api.ForkClosedException;
import io.github.invince.taskengine.model.OutboxEntry;
import io.github.invince.taskengine.model.TaskId;
import java.util.ArrayList;
import io.github.invince.taskengine.model.Delivery;
import io.github.invince.taskengine.model.Envelope;
import io.github.invince.taskengine.model.ForkSnapshot;
import io.github.invince.taskengine.model.ForkSpec;
import io.github.invince.taskengine.model.ForkState;
import io.github.invince.taskengine.model.TaskError;
import io.github.invince.taskengine.model.TaskRecord;
import io.github.invince.taskengine.model.TaskState;
import io.github.invince.taskengine.spi.TransitionPlan;
import io.github.invince.taskengine.spi.TransitionPlan.Mutation;
import io.github.invince.taskengine.spi.VersionGuard;
import java.time.Instant;
import java.util.List;

/**
 * Pure transition planner: snapshot + event in, TransitionPlan (or a no-plan
 * outcome) out. No backend types, no IO. Structural transitions are REQUIRED;
 * completion-class transitions are SKIP (atomic deltas + fencing inside apply).
 */
public final class LedgerPolicy {

    public enum TransitionKind { APPLIED, STALE, CANCELLED }

    public record Outcome(TransitionPlan plan, TransitionKind kind) {
        public static Outcome applied(TransitionPlan plan) { return new Outcome(plan, TransitionKind.APPLIED); }
        public static Outcome stale() { return new Outcome(null, TransitionKind.STALE); }
        public static Outcome cancelled(TransitionPlan plan) { return new Outcome(plan, TransitionKind.CANCELLED); }
        public boolean hasPlan() { return plan != null; }
    }

    public record StartOutcome(ForkLedgerStart decision, TransitionPlan plan) {}

    public enum ForkLedgerStart { PROCEED, SKIP_TERMINAL, SKIP_STALE, SKIP_CANCELLED }

    public TransitionPlan planCreate(ForkSpec spec) {
        return new TransitionPlan(spec.forkId(), 0, VersionGuard.REQUIRED, false, 0,
                List.of(new Mutation.CreateFork(spec)));
    }

    /** Submit outcome handled by caller for dedupe; this plans the fresh-submit case. */
    public TransitionPlan planSubmit(ForkSnapshot snap, Envelope env) {
        if (snap.state() != ForkState.OPEN) {
            throw new ForkClosedException(
                    "fork " + snap.forkId() + " is " + snap.state());
        }
        if (snap.submitted() >= snap.maxTasks()) {
            throw new IllegalStateException("fork " + snap.forkId() + " is full (maxTasks=" + snap.maxTasks() + ")");
        }
        long seq = snap.nextSequence() + 1;
        Envelope sequenced = env.withSequence(seq);
        return new TransitionPlan(snap.forkId(), snap.version(), VersionGuard.REQUIRED, true, seq, List.of(
                new Mutation.SetTask(env.taskId(), TaskState.QUEUED, 0, null, null, null, null, null, false),
                new Mutation.UpdateFork(null, 1, 0, 0, 0, 1, 0, null),
                new Mutation.Enqueue(sequenced)));
    }

    public StartOutcome planStart(ForkSnapshot snap, Delivery delivery) {
        if (snap.state() == ForkState.CANCELLED) {
            return new StartOutcome(ForkLedgerStart.SKIP_CANCELLED, null);
        }
        TaskRecord rec = snap.task(delivery.envelope().taskId());
        if (rec == null || isTerminal(rec.state())) {
            return new StartOutcome(ForkLedgerStart.SKIP_TERMINAL, null);
        }
        if (rec.state() == TaskState.CANCELLED || rec.cancelRequested()) {
            return new StartOutcome(ForkLedgerStart.SKIP_CANCELLED, null);
        }
        int effective = delivery.effectiveAttempt();
        if (effective < rec.attempt()) {
            return new StartOutcome(ForkLedgerStart.SKIP_STALE, null);
        }
        if (rec.state() == TaskState.RUNNING && rec.attempt() == effective
                && rec.owner() != null && !rec.owner().equals(delivery.consumerId())) {
            return new StartOutcome(ForkLedgerStart.SKIP_STALE, null);
        }
        TransitionPlan plan = new TransitionPlan(snap.forkId(), snap.version(), VersionGuard.SKIP, false, 0,
                List.of(new Mutation.SetTask(rec.taskId(), TaskState.RUNNING, effective, null, null, null,
                        delivery.consumerId(), Instant.now(), rec.cancelRequested())));
        return new StartOutcome(ForkLedgerStart.PROCEED, plan);
    }

    public Outcome planSucceed(ForkSnapshot snap, Delivery delivery, Object result) {
        return planSucceed(snap, delivery, result, List.of());
    }

    public Outcome planSucceed(ForkSnapshot snap, Delivery delivery, Object result,
                               List<OutboxEntry> outbox) {
        TaskRecord rec = snap.task(delivery.envelope().taskId());
        String invalid = invalidReason(snap, rec, delivery);
        if (invalid != null) return outcomeForInvalid(snap, rec, invalid);
        Instant now = Instant.now();
        boolean settle = snap.state() == ForkState.SEALED && snap.pending() - 1 == 0;
        var mutations = new ArrayList<Mutation>(List.of(
                new Mutation.SetTask(rec.taskId(), TaskState.SUCCEEDED, rec.attempt(), null, null, now,
                        rec.owner(), rec.startedAt(), false),
                new Mutation.AppendResult(rec.sequence(), rec.taskId(), result),
                new Mutation.UpdateFork(settle ? ForkState.DONE : null, -1, 1, 0, 0, 0, 0, settle ? now : null)));
        if (outbox != null) outbox.forEach(e -> mutations.add(new Mutation.AppendOutbox(e)));
        return Outcome.applied(new TransitionPlan(snap.forkId(), snap.version(), VersionGuard.SKIP, false, 0, mutations));
    }

    public Outcome planRetry(ForkSnapshot snap, Delivery delivery, TaskError error, Instant dueAt) {
        TaskRecord rec = snap.task(delivery.envelope().taskId());
        String invalid = invalidReason(snap, rec, delivery);
        if (invalid != null) return outcomeForInvalid(snap, rec, invalid);
        int next = rec.attempt() + 1;
        Envelope nextEnv = delivery.envelope().withAttempt(next);
        return Outcome.applied(new TransitionPlan(snap.forkId(), snap.version(), VersionGuard.SKIP, true, 0, List.of(
                new Mutation.SetTask(rec.taskId(), TaskState.READY, next, error, dueAt, null,
                        null, rec.startedAt(), false),
                new Mutation.ScheduleDelayed(nextEnv, dueAt))));
    }

    public Outcome planFail(ForkSnapshot snap, Delivery delivery, TaskError error) {
        return planFail(snap, delivery, error, List.of());
    }

    public Outcome planFail(ForkSnapshot snap, Delivery delivery, TaskError error,
                            List<OutboxEntry> outbox) {
        TaskRecord rec = snap.task(delivery.envelope().taskId());
        String invalid = invalidReason(snap, rec, delivery);
        if (invalid != null) return outcomeForInvalid(snap, rec, invalid);
        Instant now = Instant.now();
        boolean settle = snap.state() == ForkState.SEALED && snap.pending() - 1 == 0;
        var mutations = new ArrayList<Mutation>(List.of(
                new Mutation.SetTask(rec.taskId(), TaskState.DEAD_LETTERED, rec.attempt(), error, null, now,
                        rec.owner(), rec.startedAt(), false),
                new Mutation.WriteDeadLetter(delivery.envelope(), error),
                new Mutation.UpdateFork(settle ? ForkState.DONE : null, -1, 0, 1, 0, 0, 0, settle ? now : null)));
        if (outbox != null) outbox.forEach(e -> mutations.add(new Mutation.AppendOutbox(e)));
        return Outcome.applied(new TransitionPlan(snap.forkId(), snap.version(), VersionGuard.SKIP, false, 0, mutations));
    }

    /** Returns a plan only for not-started tasks; running tasks get a cancel marker plan. */
    public Outcome planCancelTask(ForkSnapshot snap, TaskId taskId, TaskError reason) {
        TaskRecord rec = snap.task(taskId);
        if (rec == null || isTerminal(rec.state())) return Outcome.stale();
        Instant now = Instant.now();
        if (rec.state() == TaskState.RUNNING) {
            return Outcome.applied(new TransitionPlan(snap.forkId(), snap.version(), VersionGuard.SKIP, false, 0,
                    List.of(new Mutation.SetTask(taskId, TaskState.RUNNING, rec.attempt(), reason, null, null,
                            rec.owner(), rec.startedAt(), true))));
        }
        boolean settle = snap.state() == ForkState.SEALED && snap.pending() - 1 == 0;
        return Outcome.applied(new TransitionPlan(snap.forkId(), snap.version(), VersionGuard.SKIP, false, 0, List.of(
                new Mutation.SetTask(taskId, TaskState.CANCELLED, rec.attempt(), reason, null, now,
                        rec.owner(), rec.startedAt(), true),
                new Mutation.UpdateFork(settle ? ForkState.DONE : null, -1, 0, 0, 1, 0, 0, settle ? now : null))));
    }

    public TransitionPlan planSeal(ForkSnapshot snap) {
        if (snap.state() != ForkState.OPEN) return null;
        Instant now = Instant.now();
        if (snap.pending() == 0) {
            return new TransitionPlan(snap.forkId(), snap.version(), VersionGuard.REQUIRED, false, 0,
                    List.of(new Mutation.UpdateFork(ForkState.DONE, 0, 0, 0, 0, 0, 0, now)));
        }
        return new TransitionPlan(snap.forkId(), snap.version(), VersionGuard.REQUIRED, false, 0,
                List.of(new Mutation.UpdateFork(ForkState.SEALED, 0, 0, 0, 0, 0, 0, null)));
    }

    public TransitionPlan planCancelFork(ForkSnapshot snap, TaskError reason) {
        if (snap.state() == ForkState.DONE || snap.state() == ForkState.CANCELLED || snap.state() == ForkState.EXPIRED) {
            return null;
        }
        return new TransitionPlan(snap.forkId(), snap.version(), VersionGuard.REQUIRED, false, 0, List.of(
                new Mutation.UpdateFork(ForkState.CANCELLED, 0, 0, 0, 0, 0, 0, Instant.now()),
                new Mutation.CancelSubtree(reason)));
    }

    static boolean isTerminal(TaskState s) {
        return s == TaskState.SUCCEEDED || s == TaskState.FAILED
                || s == TaskState.CANCELLED || s == TaskState.DEAD_LETTERED;
    }

    private static String invalidReason(ForkSnapshot snap, TaskRecord rec, Delivery delivery) {
        if (rec == null) return "missing";
        if (isTerminal(rec.state())) return "terminal";
        if (snap.state() == ForkState.CANCELLED || rec.cancelRequested() || rec.state() == TaskState.CANCELLED) return "cancelled";
        int effective = delivery.effectiveAttempt();
        if (rec.attempt() != effective) return "stale";
        return null;
    }

    private Outcome outcomeForInvalid(ForkSnapshot snap, TaskRecord rec, String reason) {
        if ("cancelled".equals(reason) && rec != null && rec.state() == TaskState.RUNNING) {
            Instant now = Instant.now();
            boolean settle = snap.state() == ForkState.SEALED && snap.pending() - 1 == 0;
            return Outcome.cancelled(new TransitionPlan(snap.forkId(), snap.version(), VersionGuard.SKIP, false, 0, List.of(
                    new Mutation.SetTask(rec.taskId(), TaskState.CANCELLED, rec.attempt(), rec.error(), null, now,
                            rec.owner(), rec.startedAt(), true),
                    new Mutation.UpdateFork(settle ? ForkState.DONE : null, -1, 0, 0, 1, 0, 0, settle ? now : null))));
        }
        return Outcome.stale();
    }
}
