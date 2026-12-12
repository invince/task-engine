package io.github.invince.taskengine;

/** Filter for listing workers; null kind matches all kinds. */
public record WorkerQuery(String queue, WorkerKind kind) {}
