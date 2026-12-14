package io.github.invince.taskengine.engine;
import lombok.extern.slf4j.Slf4j;

import io.github.invince.taskengine.api.TaskContext;
import io.github.invince.taskengine.api.TaskRef;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import io.github.invince.taskengine.lifecycle.TaskOutcome;
import java.util.ArrayList;
import java.util.List;

/**
 * Combines engine-level and type-level hooks in the documented order and
 * isolates failures. Order: engine hooks first for forward hooks,
 * type hooks first for afterExecute (unwind).
 */
@Slf4j
final class LifecycleChain {

    private final List<TaskLifecycle> engineHooks;

    LifecycleChain(List<TaskLifecycle> engineHooks) {
        this.engineHooks = engineHooks == null ? List.of() : List.copyOf(engineHooks);
    }

    private List<TaskLifecycle> combined(List<TaskLifecycle> typeHooks) {
        List<TaskLifecycle> all = new ArrayList<>(engineHooks);
        all.addAll(typeHooks);
        return all;
    }

    void onSubmitted(TaskRef ref, List<TaskLifecycle> typeHooks) {
        for (TaskLifecycle h : combined(typeHooks)) {
            try { h.onSubmitted(ref); } catch (Throwable t) { log.warn("onSubmitted hook failed", t); }
        }
    }

    void beforeExecute(TaskContext ctx, List<TaskLifecycle> typeHooks) {
        for (TaskLifecycle h : combined(typeHooks)) {
            h.beforeExecute(ctx);  // propagates: beforeExecute failure fails the task
        }
    }

    void onSuccess(TaskContext ctx, Object result, List<TaskLifecycle> typeHooks) {
        for (TaskLifecycle h : combined(typeHooks)) {
            try { h.onSuccess(ctx, result); } catch (Throwable t) { log.warn("onSuccess hook failed", t); }
        }
        for (TaskLifecycle h : combined(typeHooks)) {
            // NOT isolated: outbox entries are part of the atomic terminal plan.
            // A throwing onOutboxSuccess (e.g. a chain mapper) must fail the task
            // so it retries/dead-letters instead of silently losing the continuation
            // (docs/12 §14). Propagation happens before onSucceed is applied.
            h.onOutboxSuccess(ctx, result);
        }
    }

    void onRetry(TaskContext ctx, Throwable error, int nextAttempt, List<TaskLifecycle> typeHooks) {
        for (TaskLifecycle h : combined(typeHooks)) {
            try { h.onRetry(ctx, error, nextAttempt); } catch (Throwable t) { log.warn("onRetry hook failed", t); }
        }
    }

    void onFailure(TaskContext ctx, Throwable error, List<TaskLifecycle> typeHooks) {
        for (TaskLifecycle h : combined(typeHooks)) {
            try { h.onFailure(ctx, error); } catch (Throwable t) { log.warn("onFailure hook failed", t); }
        }
        for (TaskLifecycle h : combined(typeHooks)) {
            try { h.onOutboxFailure(ctx, error); } catch (Throwable t) { log.warn("onOutboxFailure hook failed", t); }
        }
    }

    void onCancelled(TaskContext ctx, List<TaskLifecycle> typeHooks) {
        for (TaskLifecycle h : combined(typeHooks)) {
            try { h.onCancelled(ctx); } catch (Throwable t) { log.warn("onCancelled hook failed", t); }
        }
    }

    void afterExecute(TaskContext ctx, TaskOutcome outcome, List<TaskLifecycle> typeHooks) {
        List<TaskLifecycle> unwind = new ArrayList<>(typeHooks);
        unwind.addAll(engineHooks);
        for (TaskLifecycle h : unwind) {
            try { h.afterExecute(ctx, outcome); } catch (Throwable t) { log.warn("afterExecute hook failed", t); }
        }
    }
}
