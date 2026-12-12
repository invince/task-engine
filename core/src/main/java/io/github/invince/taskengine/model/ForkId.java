package io.github.invince.taskengine.model;

import java.util.Objects;

/** Join-scope identity. System-generated (UUIDv7) or caller-derived from a business batch id. */
public record ForkId(String value) {
    public ForkId { Objects.requireNonNull(value, "value"); }

    public static ForkId of(String value) { return new ForkId(value); }

    public static ForkId random() { return new ForkId(Uuids.v7().toString()); }
}
