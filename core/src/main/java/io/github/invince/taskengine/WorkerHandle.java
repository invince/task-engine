package io.github.invince.taskengine;

/** Identity of one provisioned worker unit. */
public record WorkerHandle(String id, WorkerKind kind, String queue) {}
