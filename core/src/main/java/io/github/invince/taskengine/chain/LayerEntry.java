package io.github.invince.taskengine.chain;

import io.github.invince.taskengine.api.EngineConfig;
import io.github.invince.taskengine.api.TaskType;
import java.util.Objects;
import java.util.function.Function;

/**
 * One entry of a chain layer: an engine config + task type + the mapper
 * that turns the previous layer's stage result into this entry's input.
 * The engine is created by the builder (decorated type registered), so a
 * layer is declared as a list of these entries — size 1 is a plain next
 * step, larger sizes are a parallel layer continuing from the same parent.
 */
public record LayerEntry<I, O>(EngineConfig config, TaskType<I, O> type,
                               Function<Object, ?> fromPrevious) {
    public LayerEntry {
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(type, "type");
        // fromPrevious may be null only for the root (head) entry; the builder validates placement.
    }
}
