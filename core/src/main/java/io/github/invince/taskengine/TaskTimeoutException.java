package io.github.invince.taskengine;

/** Produced by the runtime when an attempt exceeds its deadline/timeout. */
public class TaskTimeoutException extends TaskException {
    public TaskTimeoutException(String message) { super(message); }
}
