package io.github.invince.taskengine.api;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.github.invince.taskengine.model.RetryPolicy;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class RetryPolicyTest {
    @Test
    void exponentialDelaysGrowAndCap() {
        var p = RetryPolicy.exponential(6, Duration.ofSeconds(1), 2.0, Duration.ofSeconds(5));
        assertEquals(Duration.ofSeconds(1), p.delayForAttempt(2));
        assertEquals(Duration.ofSeconds(2), p.delayForAttempt(3));
        assertEquals(Duration.ofSeconds(4), p.delayForAttempt(4));
        assertEquals(Duration.ofSeconds(5), p.delayForAttempt(6), "capped at maxDelay");
    }

    @Test
    void attemptsLeftBoundary() {
        var p = RetryPolicy.exponential(3, Duration.ofMillis(10));
        assertTrue(p.hasAttemptsLeft(1));
        assertTrue(p.hasAttemptsLeft(2));
        assertFalse(p.hasAttemptsLeft(3));
    }

    @Test
    void noneAllowsSingleAttempt() {
        var p = RetryPolicy.none();
        assertEquals(1, p.maxAttempts());
        assertEquals(Duration.ZERO, p.delayForAttempt(2));
        assertFalse(p.hasAttemptsLeft(1));
    }

    @Test
    void fixedDelayIsConstant() {
        var p = RetryPolicy.fixed(4, Duration.ofMillis(50));
        assertEquals(Duration.ofMillis(50), p.delayForAttempt(2));
        assertEquals(Duration.ofMillis(50), p.delayForAttempt(4));
    }

    @Test
    void invalidArgsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> new RetryPolicy(0, Duration.ZERO, 1.0, Duration.ZERO));
        assertThrows(IllegalArgumentException.class,
                () -> new RetryPolicy(1, Duration.ZERO, 0.5, Duration.ZERO));
    }
}
