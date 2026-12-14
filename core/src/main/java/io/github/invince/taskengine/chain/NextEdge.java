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
 * element (1:N); anything else is a single next input (1:1). Expansion is
 * capped by {@code maxFanOut} (docs/12 §9): exceeding it is handled as a
 * mapper failure — the source stage dead-letters and no partial fan-out
 * is enqueued. {@code maxFanOut <= 0} means unlimited.
 *
 * <p>There is intentionally no main/side distinction on the edge: every
 * edge is delivered the same way (recorded in the terminal plan, relayed
 * to the bound target, waited by cascade join). Use the {@link #main} /
 * {@link #notify} factories purely as call-site readability for the edge's
 * role in the pipeline.
 */
public record NextEdge(TaskEngine target, TaskType<?, ?> nextType,
                       Function<Object, ?> mapper, Function<Throwable, ?> failureMapper,
                       int maxFanOut) {

    /** Default fan-out cap for edges created without an explicit limit. */
    public static final int DEFAULT_MAX_FAN_OUT = 1024;

    public NextEdge {
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(nextType, "nextType");
        if ((mapper == null) == (failureMapper == null)) {
            throw new IllegalArgumentException(
                    "next edge needs exactly one of mapper / failureMapper");
        }
        if (maxFanOut < 0) {
            throw new IllegalArgumentException("maxFanOut must be >= 0 (0 = unlimited)");
        }
    }

    /** Edge with the {@link #DEFAULT_MAX_FAN_OUT} fan-out cap. */
    public NextEdge(TaskEngine target, TaskType<?, ?> nextType,
                    Function<Object, ?> mapper, Function<Throwable, ?> failureMapper) {
        this(target, nextType, mapper, failureMapper, DEFAULT_MAX_FAN_OUT);
    }

    /** Pipeline-advancing edge (1:1 or 1:N depending on the mapper result). */
    public static NextEdge main(TaskEngine target, TaskType<?, ?> nextType, Function<Object, ?> mapper) {
        return new NextEdge(target, nextType, mapper, null);
    }

    /** Pipeline-advancing edge with an explicit fan-out cap (docs/12 §9). */
    public static NextEdge main(TaskEngine target, TaskType<?, ?> nextType, Function<Object, ?> mapper,
                                int maxFanOut) {
        return new NextEdge(target, nextType, mapper, null, maxFanOut);
    }

    /** Side-effect notification edge: delivered like a chain edge, not main flow. */
    public static NextEdge notify(TaskEngine target, TaskType<?, ?> nextType, Function<Object, ?> mapper) {
        return new NextEdge(target, nextType, mapper, null);
    }

    /** Side-effect notification edge with an explicit fan-out cap. */
    public static NextEdge notify(TaskEngine target, TaskType<?, ?> nextType, Function<Object, ?> mapper,
                                  int maxFanOut) {
        return new NextEdge(target, nextType, mapper, null, maxFanOut);
    }

    /** Failure (compensation) edge: fires when the source stage dead-letters. */
    public static NextEdge onFailure(TaskEngine target, TaskType<?, ?> nextType,
                                     Function<Throwable, ?> mapper) {
        return new NextEdge(target, nextType, null, mapper);
    }

    /** Failure edge with an explicit fan-out cap. */
    public static NextEdge onFailure(TaskEngine target, TaskType<?, ?> nextType,
                                     Function<Throwable, ?> mapper, int maxFanOut) {
        return new NextEdge(target, nextType, null, mapper, maxFanOut);
    }
}
