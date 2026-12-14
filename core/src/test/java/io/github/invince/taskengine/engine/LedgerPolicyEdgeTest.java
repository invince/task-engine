package io.github.invince.taskengine.engine;

import static org.junit.jupiter.api.Assertions.*;

import io.github.invince.taskengine.api.ForkClosedException;
import io.github.invince.taskengine.api.Priority;
import io.github.invince.taskengine.model.*;
import io.github.invince.taskengine.spi.TransitionPlan;
import io.github.invince.taskengine.spi.VersionGuard;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import org.junit.jupiter.api.Test;

class LedgerPolicyEdgeTest {
    private final LedgerPolicy p = new LedgerPolicy();
    private final ForkId fork = ForkId.of("f1");
    private final TaskId task = TaskId.of("t1");

    private Envelope env(int attempt) {
        return new Envelope(task, fork, "a.b", 1, attempt, "in", RetryPolicy.none(), null, Priority.NORMAL, null, Map.of(), Instant.now(), null, null);
    }
    private TaskRecord rec(TaskState s, int attempt, String owner, boolean cancelReq) {
        return new TaskRecord(task, s, attempt, 1, "a.b", null, null, null, owner, Instant.now(), null, cancelReq, null);
    }
    private ForkSnapshot snap(ForkState st, long pending, long submitted, TaskRecord... recs) {
        Map<TaskId, TaskRecord> m = new HashMap<>();
        for (var r : recs) m.put(r.taskId(), r);
        return new ForkSnapshot(fork, 7, st, submitted, pending, 0, 0, 0, 0, submitted, 2, ResultMode.AGGREGATE, Instant.now(), null, null, m, Set.of());
    }
    private Delivery del(int envAttempt, int delCount, String consumer) {
        return new Delivery(env(envAttempt), "d1", delCount, consumer);
    }

    @Test void planCreate() {
        var spec = new ForkSpec(fork, "n", ResultMode.PER_TASK, Duration.ofHours(1), 5, Map.of("k","v"));
        var plan = p.planCreate(spec);
        assertEquals(0, plan.expectedVersion()); assertEquals(VersionGuard.REQUIRED, plan.guard());
        assertEquals(1, plan.mutations().size());
        assertTrue(plan.mutations().get(0) instanceof TransitionPlan.Mutation.CreateFork c && c.spec() == spec);
    }

    @Test void submitOnNonOpenStatesThrowsAndFullForkThrows() {
        for (var st : List.of(ForkState.SEALED, ForkState.DONE, ForkState.CANCELLED, ForkState.EXPIRED)) {
            assertThrows(ForkClosedException.class, () -> p.planSubmit(snap(st, 0, 0), env(1)), st.name());
        }
        var full = snap(ForkState.OPEN, 2, 2); // maxTasks=2
        assertThrows(IllegalStateException.class, () -> p.planSubmit(full, env(1)));
        var ok = p.planSubmit(snap(ForkState.OPEN, 0, 1), env(1));
        assertEquals(2, ok.sequence()); assertEquals(VersionGuard.REQUIRED, ok.guard()); assertTrue(ok.criticalWrite());
        var enq = (TransitionPlan.Mutation.Enqueue) ok.mutations().get(2);
        assertEquals(2, enq.envelope().sequence());
    }

    @Test void startDecisionsMatrix() {
        // cancelled fork
        assertEquals(LedgerPolicy.ForkLedgerStart.SKIP_CANCELLED,
            p.planStart(snap(ForkState.CANCELLED, 1, 1, rec(TaskState.QUEUED,1,"w",false)), del(1,1,"w2")).decision());
        // missing record -> SKIP_TERMINAL
        assertEquals(LedgerPolicy.ForkLedgerStart.SKIP_TERMINAL,
            p.planStart(snap(ForkState.SEALED, 0, 0), del(1,1,"w2")).decision());
        // terminal states
        for (var st : List.of(TaskState.SUCCEEDED, TaskState.FAILED, TaskState.CANCELLED, TaskState.DEAD_LETTERED)) {
            assertEquals(LedgerPolicy.ForkLedgerStart.SKIP_TERMINAL,
                p.planStart(snap(ForkState.SEALED, 0, 1, rec(st,1,"w",false)), del(1,1,"w")).decision(), st.name());
        }
        // cancelRequested on non-terminal
        assertEquals(LedgerPolicy.ForkLedgerStart.SKIP_CANCELLED,
            p.planStart(snap(ForkState.SEALED, 1, 1, rec(TaskState.QUEUED,1,"w",true)), del(1,1,"w2")).decision());
        // stale effective attempt < record attempt
        assertEquals(LedgerPolicy.ForkLedgerStart.SKIP_STALE,
            p.planStart(snap(ForkState.SEALED, 1, 1, rec(TaskState.QUEUED,3,"w",false)), del(1,1,"w2")).decision());
        // RUNNING by another owner at same attempt -> stale; same owner -> proceed
        assertEquals(LedgerPolicy.ForkLedgerStart.SKIP_STALE,
            p.planStart(snap(ForkState.SEALED, 1, 1, rec(TaskState.RUNNING,1,"ownerA",false)), del(1,1,"ownerB")).decision());
        var same = p.planStart(snap(ForkState.SEALED, 1, 1, rec(TaskState.RUNNING,1,"ownerA",false)), del(1,1,"ownerA"));
        assertEquals(LedgerPolicy.ForkLedgerStart.PROCEED, same.decision()); assertNotNull(same.plan());
        // RUNNING with null owner -> proceed
        assertEquals(LedgerPolicy.ForkLedgerStart.PROCEED,
            p.planStart(snap(ForkState.SEALED, 1, 1, rec(TaskState.RUNNING,1,null,false)), del(1,1,"any")).decision());
        // READY proceed sets RUNNING with effective attempt (max of env/delivery)
        var ready = p.planStart(snap(ForkState.SEALED, 1, 1, rec(TaskState.READY,2,null,false)), del(1,2,"w9"));
        assertEquals(LedgerPolicy.ForkLedgerStart.PROCEED, ready.decision());
        var set = (TransitionPlan.Mutation.SetTask) ready.plan().mutations().get(0);
        assertEquals(TaskState.RUNNING, set.state()); assertEquals(2, set.attempt()); assertEquals("w9", set.owner());
        assertEquals(VersionGuard.SKIP, ready.plan().guard());
    }

    @Test void succeedInvalidOutcomes() {
        // stale attempt mismatch
        assertEquals(LedgerPolicy.TransitionKind.STALE,
            p.planSucceed(snap(ForkState.SEALED,1,1, rec(TaskState.RUNNING,2,"w",false)), del(1,1,"w"), "x").kind());
        // terminal record
        var term = p.planSucceed(snap(ForkState.SEALED,1,1, rec(TaskState.SUCCEEDED,1,"w",false)), del(1,1,"w"), "x");
        assertEquals(LedgerPolicy.TransitionKind.STALE, term.kind());
        // missing record
        assertEquals(LedgerPolicy.TransitionKind.STALE,
            p.planSucceed(snap(ForkState.SEALED,0,0), del(1,1,"w"), "x").kind());
        // cancelled fork + RUNNING -> CANCELLED outcome with booking plan settling when last
        var canc = p.planSucceed(snap(ForkState.CANCELLED,1,1, rec(TaskState.RUNNING,1,"w",false)), del(1,1,"w"), "x");
        assertEquals(LedgerPolicy.TransitionKind.CANCELLED, canc.kind());
        var set = (TransitionPlan.Mutation.SetTask) canc.plan().mutations().get(0);
        assertEquals(TaskState.CANCELLED, set.state()); assertTrue(set.cancelRequested());
        var upd = (TransitionPlan.Mutation.UpdateFork) canc.plan().mutations().get(1);
        assertEquals(1, upd.cancelledDelta()); assertEquals(-1, upd.pendingDelta());
        // cancelRequested + RUNNING -> cancelled; cancelRequested + QUEUED -> stale (no booking)
        assertEquals(LedgerPolicy.TransitionKind.CANCELLED,
            p.planSucceed(snap(ForkState.SEALED,1,1, rec(TaskState.RUNNING,1,"w",true)), del(1,1,"w"), "x").kind());
        assertEquals(LedgerPolicy.TransitionKind.STALE,
            p.planSucceed(snap(ForkState.SEALED,1,1, rec(TaskState.QUEUED,1,null,true)), del(1,1,"w"), "x").kind());
    }

    @Test void succeedOpenForkDoesNotSettleAndFailSettles() {
        var open = p.planSucceed(snap(ForkState.OPEN,1,1, rec(TaskState.RUNNING,1,"w",false)), del(1,1,"w"), "v");
        assertEquals(LedgerPolicy.TransitionKind.APPLIED, open.kind());
        var upd = (TransitionPlan.Mutation.UpdateFork) open.plan().mutations().get(2);
        assertNull(upd.state()); assertNull(upd.settledAt()); assertEquals(1, upd.succeededDelta());
        var append = (TransitionPlan.Mutation.AppendResult) open.plan().mutations().get(1);
        assertEquals("v", append.result()); assertEquals(1, append.sequence());
        // SEALED with pending>1 does not settle on fail
        var fail = p.planFail(snap(ForkState.SEALED,2,2, rec(TaskState.RUNNING,1,"w",false)), del(1,1,"w"), TaskError.of(new RuntimeException("x"), false));
        var upd2 = (TransitionPlan.Mutation.UpdateFork) fail.plan().mutations().get(2);
        assertNull(upd2.state()); assertEquals(1, upd2.failedDelta());
        // Retry invalid -> stale
        assertEquals(LedgerPolicy.TransitionKind.STALE,
            p.planRetry(snap(ForkState.SEALED,1,1, rec(TaskState.RUNNING,5,"w",false)), del(1,1,"w"), TaskError.of(new RuntimeException("x"), true), Instant.now()).kind());
    }

    @Test void cancelTaskBranches() {
        assertEquals(LedgerPolicy.TransitionKind.STALE, p.planCancelTask(snap(ForkState.OPEN,0,0), task, null).kind());
        assertEquals(LedgerPolicy.TransitionKind.STALE, p.planCancelTask(snap(ForkState.OPEN,1,1, rec(TaskState.SUCCEEDED,1,"w",false)), task, null).kind());
        // RUNNING (cooperative cancel path) -> terminal CANCELLED booking with pending decrement
        var run = p.planCancelTask(snap(ForkState.SEALED,1,1, rec(TaskState.RUNNING,2,"w",false)), task, TaskError.of(new RuntimeException("c"), false));
        assertEquals(2, run.plan().mutations().size());
        var set = (TransitionPlan.Mutation.SetTask) run.plan().mutations().get(0);
        assertEquals(TaskState.CANCELLED, set.state()); assertTrue(set.cancelRequested());
        // QUEUED unsealed -> cancelled, no settle state
        var q = p.planCancelTask(snap(ForkState.OPEN,1,1, rec(TaskState.QUEUED,0,null,false)), task, null);
        var upd = (TransitionPlan.Mutation.UpdateFork) q.plan().mutations().get(1);
        assertNull(upd.state()); assertEquals(1, upd.cancelledDelta());
        // QUEUED sealed last pending -> DONE
        var qs = p.planCancelTask(snap(ForkState.SEALED,1,1, rec(TaskState.QUEUED,0,null,false)), task, null);
        assertEquals(ForkState.DONE, ((TransitionPlan.Mutation.UpdateFork) qs.plan().mutations().get(1)).state());
    }

    @Test void sealAndCancelForkBranches() {
        assertNull(p.planSeal(snap(ForkState.SEALED,1,1)));
        assertNull(p.planSeal(snap(ForkState.DONE,0,0)));
        var sealed = p.planSeal(snap(ForkState.OPEN,3,3));
        assertEquals(ForkState.SEALED, ((TransitionPlan.Mutation.UpdateFork) sealed.mutations().get(0)).state());
        assertEquals(VersionGuard.REQUIRED, sealed.guard());
        for (var st : List.of(ForkState.DONE, ForkState.CANCELLED, ForkState.EXPIRED)) {
            assertNull(p.planCancelFork(snap(st,0,0), null), st.name());
        }
        var canc = p.planCancelFork(snap(ForkState.OPEN,1,1), TaskError.of(new RuntimeException("r"), false));
        assertEquals(2, canc.mutations().size());
        assertTrue(canc.mutations().get(1) instanceof TransitionPlan.Mutation.CancelSubtree);
        assertEquals(ForkState.CANCELLED, ((TransitionPlan.Mutation.UpdateFork) canc.mutations().get(0)).state());
        assertEquals(VersionGuard.REQUIRED, canc.guard());
    }

    @Test void isTerminalHelper() {
        assertTrue(LedgerPolicy.isTerminal(TaskState.SUCCEEDED));
        assertTrue(LedgerPolicy.isTerminal(TaskState.FAILED));
        assertTrue(LedgerPolicy.isTerminal(TaskState.CANCELLED));
        assertTrue(LedgerPolicy.isTerminal(TaskState.DEAD_LETTERED));
        assertFalse(LedgerPolicy.isTerminal(TaskState.QUEUED));
        assertFalse(LedgerPolicy.isTerminal(TaskState.RUNNING));
        assertFalse(LedgerPolicy.isTerminal(TaskState.READY));
    }
}
