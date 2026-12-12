package io.github.invince.taskengine.api;

/** Failure that must never be retried. */
public class FatalTaskException extends TaskException {
    public FatalTaskException(String message) { super(message); }
    public FatalTaskException(String message, Throwable cause) { super(message, cause); }
}
