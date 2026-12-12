package io.github.invince.taskengine.api;

/** Submit attempted on a fork that is no longer OPEN. */
public class ForkClosedException extends TaskException {
    public ForkClosedException(String message) { super(message); }
}
