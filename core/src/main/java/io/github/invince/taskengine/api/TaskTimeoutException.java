package io.github.invince.taskengine.api;

/** Produced by the runtime when an attempt exceeds its deadline/timeout. */
public class TaskTimeoutException extends TaskException {
    public TaskTimeoutException(String message) { super(message); }
}
