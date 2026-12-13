package io.github.invince.taskengine.chain;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.TaskType;
import java.util.Objects;
import java.util.function.Function;

/**
 * One outgoing edge of a chain stage: on this stage's terminal success the
 * mapper transforms the incoming stage result into the next task's input.
 * A mapper result that is an {@link Iterable} expands to one task per
 * element (1:N); anything else is a single next input (1:1).
 *
 * @param mainChain true for the pipeline-advancing edge, false for a
 *                  side-effect notification edge (delivered the same way,
 *                  but not part of the main flow definition)
 */
public record NextEdge(TaskEngine target, TaskType<?, ?> nextType,
                       Function<Object, ?> mapper, boolean mainChain) {
    public NextEdge {
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(nextType, "nextType");
        Objects.requireNonNull(mapper, "mapper");
    }

    /** Main-chain edge (1:1 or 1:N depending on the mapper result). */
    public static NextEdge main(TaskEngine target, TaskType<?, ?> nextType, Function<Object, ?> mapper) {
        return new NextEdge(target, nextType, mapper, true);
    }

    /** Side-effect notification edge: delivered like a chain edge, not main flow. */
    public static NextEdge notify(TaskEngine target, TaskType<?, ?> nextType, Function<Object, ?> mapper) {
        return new NextEdge(target, nextType, mapper, false);
    }
}
