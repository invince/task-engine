package io.github.invince.taskengine.api;

import java.time.Duration;

/**
 * Minimal submit-entry contract shared by a single TaskEngine and by
 * RoutedEngine (which fans submits out to several TaskEngines). Anything
 * beyond dispatch/call — forks, lifecycle, status — is TaskEngine-specific
 * and intentionally not part of this interface.
 */
public interface TaskDispatcher {

    /** Submit one task (single-task fork on the target engine). */
    <I, O> TaskRef dispatch(TaskType<I, O> type, I input);

    /** Submit one task and wait for its single result. */
    <I, O> O call(TaskType<I, O> type, I input, Duration timeout);
}
