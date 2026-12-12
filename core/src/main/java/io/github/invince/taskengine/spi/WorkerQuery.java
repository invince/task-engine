package io.github.invince.taskengine.spi;
import io.github.invince.taskengine.model.WorkerKind;

/** Filter for listing workers; null kind matches all kinds. */
public record WorkerQuery(String queue, WorkerKind kind) {}
