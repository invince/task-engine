package io.github.invince.taskengine.api;

import io.github.invince.taskengine.model.RetryPolicy;
import java.time.Instant;
import java.util.Map;
import lombok.Builder;

/** Per-submission options. Nullable fields fall back per the resolution chains in the docs.
 *  {@code traceparent} is an optional W3C trace context propagated with the envelope. */
@Builder
public record TaskOptions(
        String idempotencyKey,
        RetryPolicy retryPolicy,
        Priority priority,
        Instant deadline,
        Map<String, String> tags,
        String traceparent) {

    public TaskOptions {
        priority = priority == null ? Priority.NORMAL : priority;
        tags = tags == null ? Map.of() : Map.copyOf(tags);
    }

    public static TaskOptions defaults() {
        return builder().build();
    }
}
