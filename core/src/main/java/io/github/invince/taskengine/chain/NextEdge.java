package io.github.invince.taskengine.chain;

import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.api.TaskType;
import java.util.Objects;
import java.util.function.Function;

/**
 * One outgoing edge of a chain stage. Exactly one mapper is set:
 * <ul>
 *   <li>success edge ({@link #mapper}): on this stage's terminal success the
 *       mapper transforms the incoming stage result into the next task's
 *       input;</li>
 *   <li>failure edge ({@link #failureMapper}, via {@link #onFailure}): when
 *       this stage dead-letters, the mapper transforms the failure into the
 *       next task's input (compensation); the failed stage's own terminal
 *       state is unaffected.</li>
 * </ul>
 * A mapper result that is an {@link Iterable} expands to one task per
 * element (1:N); anything else is a single next input (1:1).
 *
 * <p>There is intentionally no main/side distinction on the edge: every
 * edge is delivered the same way (recorded in the terminal plan, relayed
 * to the bound target, waited by cascade join). Use the {@link #main} /
 * {@link #notify} factories purely as call-site readability for the edge's
 * role in the pipeline.
 */
public record NextEdge(TaskEngine target, TaskType<?, ?> nextType,
                       Function<Object, ?> mapper, Function<Throwable, ?> failureMapper) {

    public NextEdge {
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(nextType, "nextType");
        if ((mapper == null) == (failureMapper == null)) {
            throw new IllegalArgumentException(
                    "next edge needs exactly one of mapper / failureMapper");
        }
    }

    /** Pipeline-advancing edge (1:1 or 1:N depending on the mapper result). */
    public static NextEdge main(TaskEngine target, TaskType<?, ?> nextType, Function<Object, ?> mapper) {
        return new NextEdge(target, nextType, mapper, null);
    }

    /** Side-effect notification edge: delivered like a chain edge, not main flow. */
    public static NextEdge notify(TaskEngine target, TaskType<?, ?> nextType, Function<Object, ?> mapper) {
        return new NextEdge(target, nextType, mapper, null);
    }

    /** Failure (compensation) edge: fires when the source stage dead-letters. */
    public static NextEdge onFailure(TaskEngine target, TaskType<?, ?> nextType,
                                     Function<Throwable, ?> mapper) {
        return new NextEdge(target, nextType, null, mapper);
    }
}
