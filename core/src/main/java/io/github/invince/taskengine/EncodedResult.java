package io.github.invince.taskengine;

/** One stored successful result as read back from a backend. */
public record EncodedResult(long sequence, TaskId taskId, String typeId, Object value) {}
