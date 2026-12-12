package io.github.invince.taskengine.api;

/** Base type for task execution failures recognised by the runtime. */
public class TaskException extends RuntimeException {
    public TaskException(String message) { super(message); }
    public TaskException(String message, Throwable cause) { super(message, cause); }
}
