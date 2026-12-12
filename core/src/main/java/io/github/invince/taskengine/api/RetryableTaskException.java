package io.github.invince.taskengine.api;

/** Failure that may be retried while attempts remain. */
public class RetryableTaskException extends TaskException {
    public RetryableTaskException(String message) { super(message); }
    public RetryableTaskException(String message, Throwable cause) { super(message, cause); }
}
