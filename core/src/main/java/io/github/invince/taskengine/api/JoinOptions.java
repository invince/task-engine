package io.github.invince.taskengine.api;

/** Join behaviour. Note includeLinked is retained for the (deferred) link extension. */
public record JoinOptions(
        FailureMode failureMode,
        boolean autoSeal,
        boolean cancelOnTimeout,
        boolean includeLinked) {

    public enum FailureMode { FAIL_FAST, WAIT_ALL }

    public JoinOptions {
        failureMode = failureMode == null ? FailureMode.FAIL_FAST : failureMode;
    }

    public static JoinOptions defaults() {
        return new JoinOptions(FailureMode.FAIL_FAST, true, false, false);
    }
}
