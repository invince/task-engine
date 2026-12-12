package io.github.invince.taskengine.model;

import java.util.Objects;
import java.util.UUID;

/** Logical task identity; stable across retries of the same task. */
public record TaskId(String value) {
    public TaskId { Objects.requireNonNull(value, "value"); }

    public static TaskId of(String value) { return new TaskId(value); }

    /** Time-ordered UUIDv7. */
    public static TaskId random() { return new TaskId(Uuids.v7().toString()); }
}
