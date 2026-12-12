package io.github.invince.taskengine.api;
import io.github.invince.taskengine.model.RetryPolicy;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

/** Per-submission options. Nullable fields fall back per the resolution chains in the docs. */
public record TaskOptions(
        String idempotencyKey,
        RetryPolicy retryPolicy,
        Priority priority,
        Instant deadline,
        Map<String, String> tags) {

    public TaskOptions {
        priority = priority == null ? Priority.NORMAL : priority;
        tags = tags == null ? Map.of() : Map.copyOf(tags);
    }

    public static TaskOptions defaults() {
        return new TaskOptions(null, null, Priority.NORMAL, null, Map.of());
    }

    public static Builder builder() { return new Builder(); }

    public static final class Builder {
        private String idempotencyKey;
        private RetryPolicy retryPolicy;
        private Priority priority = Priority.NORMAL;
        private Instant deadline;
        private Map<String, String> tags = Map.of();

        public Builder idempotencyKey(String key) { this.idempotencyKey = key; return this; }
        public Builder retryPolicy(RetryPolicy policy) { this.retryPolicy = policy; return this; }
        public Builder priority(Priority p) { this.priority = Objects.requireNonNull(p); return this; }
        public Builder deadline(Instant d) { this.deadline = d; return this; }
        public Builder tags(Map<String, String> t) { this.tags = t; return this; }
        public TaskOptions build() { return new TaskOptions(idempotencyKey, retryPolicy, priority, deadline, tags); }
    }
}
