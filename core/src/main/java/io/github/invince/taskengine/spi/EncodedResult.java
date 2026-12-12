package io.github.invince.taskengine.spi;
import io.github.invince.taskengine.model.TaskId;

/** One stored successful result as read back from a backend. */
public record EncodedResult(long sequence, TaskId taskId, String typeId, Object value) {}
