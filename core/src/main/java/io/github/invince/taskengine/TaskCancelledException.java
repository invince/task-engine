package io.github.invince.taskengine;

/** The attempt observed cancellation. */
public class TaskCancelledException extends TaskException {
    public TaskCancelledException(String message) { super(message); }
    public TaskCancelledException(String message, Throwable cause) { super(message, cause); }
}
