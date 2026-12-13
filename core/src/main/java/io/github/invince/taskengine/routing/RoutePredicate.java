package io.github.invince.taskengine.routing;

import io.github.invince.taskengine.api.TaskOptions;

/**
 * Routing predicate evaluated at submit time against the task input.
 * Pure decision logic: throwing aborts the submit with the exception wrapped
 * in IllegalStateException (the task is never queued on a failed evaluation).
 */
@FunctionalInterface
public interface RoutePredicate<I> {
    boolean test(I input, TaskOptions options);
}
