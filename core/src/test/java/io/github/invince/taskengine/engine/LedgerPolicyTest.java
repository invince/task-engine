package io.github.invince.taskengine.engine;
import io.github.invince.taskengine.api.Priority;
import io.github.invince.taskengine.model.ResultMode;
import io.github.invince.taskengine.model.TaskError;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.model.Delivery;
import io.github.invince.taskengine.model.Envelope;
import io.github.invince.taskengine.api.ForkClosedException;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.model.ForkSnapshot;
import io.github.invince.taskengine.model.ForkState;
import io.github.invince.taskengine.model.RetryPolicy;
import io.github.invince.taskengine.model.TaskId;
import io.github.invince.taskengine.model.TaskRecord;
import io.github.invince.taskengine.model.TaskState;
import io.github.invince.taskengine.spi.TransitionPlan;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class LedgerPolicyTest {
    private final LedgerPolicy policy = new LedgerPolicy();
    private final ForkId fork = ForkId.of("fork-1");
    private final TaskId task = TaskId.of("task-1");

    private Envelope envelope() {
        return new Envelope(task, fork, "demo.echo", 0, 1, "in",
                RetryPolicy.exponential(3, Duration.ofMillis(10)),
                null, io.github.invince.taskengine.api.Priority.NORMAL, null,
                Map.of(), Instant.now(), null, null);
    }

    private ForkSnapshot snapshot(ForkState state, long pending, Map<TaskId, TaskRecord> tasks) {
        return new ForkSnapshot(fork, 7, state, tasks.size(), pending, 0, 0, 0, 0,
                tasks.size(), 1000, io.github.invince.taskengine.model.ResultMode.AGGREGATE,
                Instant.now(), null, null, tasks, java.util.Set.of());
    }

    private TaskRecord record(TaskState state, int attempt) {
        return new TaskRecord(task, state, attempt, 1, "demo.echo", null, null, null,
                "worker-1", Instant.now(), null, false, null);
    }

    @Test
    void succeedAndFailPlansCarryOutboxMutations() {
        var snap = snapshot(ForkState.SEALED, 1, Map.of(task, record(TaskState.RUNNING, 1)));
        var entry = new io.github.invince.taskengine.model.OutboxEntry("e1", task, fork, "demo.notify",
                "payload", Instant.now());
        var succeed = policy.planSucceed(snap, new Delivery(envelope(), "d1", 1, "worker-1"), "out", List.of(entry));
        assertTrue(succeed.plan().mutations().stream().anyMatch(m -> m instanceof TransitionPlan.Mutation.AppendOutbox a
                && a.entry().equals(entry)));
        var fail = policy.planFail(snap, new Delivery(envelope(), "d1", 1, "worker-1"),
                TaskError.of(new RuntimeException("x"), false), List.of(entry));
        assertTrue(fail.plan().mutations().stream().anyMatch(m -> m instanceof TransitionPlan.Mutation.AppendOutbox));
        // no-outbox overloads stay mutation-clean
        var plain = policy.planSucceed(snap, new Delivery(envelope(), "d1", 1, "worker-1"), "out");
        assertTrue(plain.plan().mutations().stream().noneMatch(m -> m instanceof TransitionPlan.Mutation.AppendOutbox));
    }

    @Test
    void submitAllocatesSequenceAndEnqueues() {
        var snap = snapshot(ForkState.OPEN, 0, Map.of());
        TransitionPlan plan = policy.planSubmit(snap, envelope());
        assertEquals(1, plan.sequence());
        assertEquals(3, plan.mutations().size());
        assertTrue(plan.mutations().get(2) instanceof TransitionPlan.Mutation.Enqueue);
        assertTrue(plan.criticalWrite());
    }

    @Test
    void submitOnSealedForkThrows() {
        var snap = snapshot(ForkState.SEALED, 0, Map.of());
        assertThrows(ForkClosedException.class, () -> policy.planSubmit(snap, envelope()));
    }

    @Test
    void startSkipsTerminalTask() {
        var snap = snapshot(ForkState.SEALED, 0, Map.of(task, record(TaskState.SUCCEEDED, 1)));
        var outcome = policy.planStart(snap, new Delivery(envelope(), "d1", 1, "worker-2"));
        assertEquals(LedgerPolicy.ForkLedgerStart.SKIP_TERMINAL, outcome.decision());
        assertNull(outcome.plan());
    }

    @Test
    void succeedSettlesWhenLastPending() {
        var snap = snapshot(ForkState.SEALED, 1, Map.of(task, record(TaskState.RUNNING, 1)));
        var outcome = policy.planSucceed(snap, new Delivery(envelope(), "d1", 1, "worker-1"), "out");
        assertEquals(LedgerPolicy.TransitionKind.APPLIED, outcome.kind());
        var update = (TransitionPlan.Mutation.UpdateFork) outcome.plan().mutations().get(2);
        assertEquals(ForkState.DONE, update.state());
        assertEquals(-1, update.pendingDelta());
    }

    @Test
    void retryKeepsPendingAndSchedulesDelayedCopy() {
        var snap = snapshot(ForkState.SEALED, 1, Map.of(task, record(TaskState.RUNNING, 1)));
        var err = io.github.invince.taskengine.model.TaskError.of(new RuntimeException("boom"), true);
        var outcome = policy.planRetry(snap, new Delivery(envelope(), "d1", 1, "worker-1"),
                err, Instant.now().plusSeconds(1));
        assertEquals(LedgerPolicy.TransitionKind.APPLIED, outcome.kind());
        assertTrue(outcome.plan().mutations().stream()
                .anyMatch(m -> m instanceof TransitionPlan.Mutation.ScheduleDelayed));
        var set = (TransitionPlan.Mutation.SetTask) outcome.plan().mutations().get(0);
        assertEquals(TaskState.READY, set.state());
        assertEquals(2, set.attempt());
        assertNotNull(set.visibleAt());
    }

    @Test
    void failWritesDeadLetter() {
        var snap = snapshot(ForkState.SEALED, 1, Map.of(task, record(TaskState.RUNNING, 1)));
        var err = io.github.invince.taskengine.model.TaskError.of(new RuntimeException("bad"), false);
        var outcome = policy.planFail(snap, new Delivery(envelope(), "d1", 1, "worker-1"), err);
        assertTrue(outcome.plan().mutations().stream()
                .anyMatch(m -> m instanceof TransitionPlan.Mutation.WriteDeadLetter));
    }

    @Test
    void sealEmptyForkSettlesImmediately() {
        var snap = snapshot(ForkState.OPEN, 0, Map.of());
        var plan = policy.planSeal(snap);
        assertNotNull(plan);
        var update = (TransitionPlan.Mutation.UpdateFork) plan.mutations().get(0);
        assertEquals(ForkState.DONE, update.state());
    }
}
