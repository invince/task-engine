package io.github.invince.taskengine.routing;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.TaskOptions;
import io.github.invince.taskengine.api.TaskType;
import java.util.Objects;

/**
 * One routing rule: tasks of {@code type} whose input satisfies the predicate
 * are submitted to {@code target}. Evaluation order is registration order
 * (first match wins); this record is the erased view held by RoutedEngine.
 */
public record RouteRule<I>(String ruleId, TaskType<I, ?> type,
                           RoutePredicate<? super I> predicate, TaskEngine target) {

    public RouteRule {
        Objects.requireNonNull(ruleId, "ruleId");
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(predicate, "predicate");
        Objects.requireNonNull(target, "target");
    }

    boolean matchesType(String typeId) {
        return type.id().equals(typeId);
    }

    boolean matches(I input, TaskOptions options) {
        try {
            return predicate.test(input, options);
        } catch (RuntimeException e) {
            throw new IllegalStateException("route rule failed: " + ruleId, e);
        }
    }
}
