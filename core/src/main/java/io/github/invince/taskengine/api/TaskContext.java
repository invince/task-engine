package io.github.invince.taskengine.api;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.model.TaskId;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;

/** Runtime view handed to a handler (and lifecycle hooks) for one attempt. */
public interface TaskContext {
    TaskId taskId();

    ForkId forkId();

    String typeId();

    /** 1-based execution attempt for this task. */
    int attempt();

    /** W3C trace context of the submission, when the producer set one (else null). */
    default String traceparent() {
        return null;
    }

    Instant submittedAt();

    Instant startedAt();

    Optional<Instant> deadline();

    /** Time left until the deadline, or {@code fallback} when there is none. Never negative. */
    default Duration remaining(Duration fallback) {
        return deadline()
                .map(d -> {
                    Duration left = Duration.between(Instant.now(), d);
                    return left.isNegative() ? Duration.ZERO : left;
                })
                .orElse(fallback);
    }

    CancellationToken cancellation();

    /** Request lease renewal now; workers renew automatically in the background too. */
    void heartbeat();

    /** Create a detached child fork (structured linked forks are an extension; see docs). */
    <R> Fork<R> forkDetached(ForkOptions options);

    /** Per-execution mutable tags (resource hand-off between hooks and handler). */
    Map<String, String> tags();

    /**
     * Same-engine outbox collector for notifications that must be persisted
     * atomically with this task's terminal state (see {@link Outbox}).
     */
    default Outbox outbox() {
        throw new UnsupportedOperationException("outbox is not supported by this TaskContext implementation");
    }
}
