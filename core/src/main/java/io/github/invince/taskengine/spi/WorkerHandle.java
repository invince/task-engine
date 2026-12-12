package io.github.invince.taskengine.spi;
import io.github.invince.taskengine.model.WorkerKind;

/** Identity of one provisioned worker unit. */
public record WorkerHandle(String id, WorkerKind kind, String queue) {}
