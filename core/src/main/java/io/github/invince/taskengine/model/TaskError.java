package io.github.invince.taskengine.model;

/** Cross-process-safe error snapshot recorded in the ledger / DLQ. */
public record TaskError(
        String code, String type, String message, boolean retryable, String stackTrace) {

    private static final int MAX_STACK_CHARS = 4096;

    public static TaskError of(Throwable t, boolean retryable) {
        String stack = null;
        if (t != null) {
            StringBuilder sb = new StringBuilder();
            for (StackTraceElement e : t.getStackTrace()) {
                sb.append("  at ").append(e).append('\n');
                if (sb.length() > MAX_STACK_CHARS) break;
            }
            stack = sb.length() > MAX_STACK_CHARS ? sb.substring(0, MAX_STACK_CHARS) : sb.toString();
        }
        return new TaskError(null,
                t == null ? null : t.getClass().getName(),
                t == null ? null : t.getMessage(),
                retryable, stack);
    }
}
