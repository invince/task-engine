package io.github.invince.taskengine.model;
import io.github.invince.taskengine.api.TaskType;

import java.time.Duration;
import java.util.Objects;

/** Retry behaviour owned by a TaskType; per-task overrides travel in the envelope. */
public record RetryPolicy(int maxAttempts, Duration baseDelay, double multiplier, Duration maxDelay) {
    public RetryPolicy {
        if (maxAttempts < 1) throw new IllegalArgumentException("maxAttempts must be >= 1");
        Objects.requireNonNull(baseDelay, "baseDelay");
        Objects.requireNonNull(maxDelay, "maxDelay");
        if (multiplier < 1.0) throw new IllegalArgumentException("multiplier must be >= 1.0");
    }

    public static RetryPolicy none() {
        return new RetryPolicy(1, Duration.ZERO, 1.0, Duration.ZERO);
    }

    public static RetryPolicy fixed(int maxAttempts, Duration delay) {
        return new RetryPolicy(maxAttempts, delay, 1.0, delay);
    }

    public static RetryPolicy exponential(int maxAttempts, Duration baseDelay) {
        return exponential(maxAttempts, baseDelay, 2.0, Duration.ofMinutes(1));
    }

    public static RetryPolicy exponential(int maxAttempts, Duration baseDelay, double multiplier, Duration maxDelay) {
        return new RetryPolicy(maxAttempts, baseDelay, multiplier, maxDelay);
    }

    /** Factory with argument order (attempts, base delay, max delay, multiplier). */
    public static RetryPolicy of(int maxAttempts, Duration baseDelay, Duration maxDelay, double multiplier) {
        return new RetryPolicy(maxAttempts, baseDelay, multiplier, maxDelay);
    }

    /** Delay before attempt {@code nextAttempt} (2nd attempt = index 1), capped, without jitter. */
    public Duration delayForAttempt(int nextAttempt) {
        if (maxAttempts <= 1 || baseDelay.isZero()) return Duration.ZERO;
        double scaled = baseDelay.toMillis() * Math.pow(multiplier, Math.max(0, nextAttempt - 2));
        long ms = Math.min(maxDelay.toMillis(), Math.round(scaled));
        return Duration.ofMillis(ms);
    }

    public boolean hasAttemptsLeft(int attempt) {
        return attempt < maxAttempts;
    }
}
