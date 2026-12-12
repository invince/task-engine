package io.github.invince.taskengine.engine;

import io.github.invince.taskengine.api.TaskContext;
import io.github.invince.taskengine.api.TaskRef;
import io.github.invince.taskengine.lifecycle.TaskLifecycle;
import io.github.invince.taskengine.lifecycle.TaskOutcome;
import java.util.ArrayList;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Combines engine-level and type-level hooks in the documented order and
 * isolates failures. Order: engine hooks first for forward hooks,
 * type hooks first for afterExecute (unwind).
 */
final class LifecycleChain {
    private static final Logger LOG = LoggerFactory.getLogger(LifecycleChain.class);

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
            try { h.onSubmitted(ref); } catch (Throwable t) { LOG.warn("onSubmitted hook failed", t); }
        }
    }

    void beforeExecute(TaskContext ctx, List<TaskLifecycle> typeHooks) {
        for (TaskLifecycle h : combined(typeHooks)) {
            h.beforeExecute(ctx);  // propagates: beforeExecute failure fails the task
        }
    }

    void onSuccess(TaskContext ctx, Object result, List<TaskLifecycle> typeHooks) {
        for (TaskLifecycle h : combined(typeHooks)) {
            try { h.onSuccess(ctx, result); } catch (Throwable t) { LOG.warn("onSuccess hook failed", t); }
        }
    }

    void onRetry(TaskContext ctx, Throwable error, int nextAttempt, List<TaskLifecycle> typeHooks) {
        for (TaskLifecycle h : combined(typeHooks)) {
            try { h.onRetry(ctx, error, nextAttempt); } catch (Throwable t) { LOG.warn("onRetry hook failed", t); }
        }
    }

    void onFailure(TaskContext ctx, Throwable error, List<TaskLifecycle> typeHooks) {
        for (TaskLifecycle h : combined(typeHooks)) {
            try { h.onFailure(ctx, error); } catch (Throwable t) { LOG.warn("onFailure hook failed", t); }
        }
    }

    void onCancelled(TaskContext ctx, List<TaskLifecycle> typeHooks) {
        for (TaskLifecycle h : combined(typeHooks)) {
            try { h.onCancelled(ctx); } catch (Throwable t) { LOG.warn("onCancelled hook failed", t); }
        }
    }

    void afterExecute(TaskContext ctx, TaskOutcome outcome, List<TaskLifecycle> typeHooks) {
        List<TaskLifecycle> unwind = new ArrayList<>(typeHooks);
        unwind.addAll(engineHooks);
        for (TaskLifecycle h : unwind) {
            try { h.afterExecute(ctx, outcome); } catch (Throwable t) { LOG.warn("afterExecute hook failed", t); }
        }
    }
}
