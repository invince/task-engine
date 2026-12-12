package io.github.invince.taskengine;

/** Thrown by JoinResult.requireAllSucceeded() when the join contains failures. */
public class TaskFailedException extends TaskException {
    public TaskFailedException(String message) { super(message); }
}
