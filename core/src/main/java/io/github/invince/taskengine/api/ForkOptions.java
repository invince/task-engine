package io.github.invince.taskengine.api;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.model.ResultMode;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;

/**
 * Fork creation options. Null retention/maxTasks markers are resolved against
 * engine defaults at fork creation; {@code forkId} may be caller-derived from a
 * business batch id (null = system-generated UUIDv7).
 */
public record ForkOptions(
        String name,
        ResultMode resultMode,
        Duration retention,
        int maxTasks,
        boolean includeLinkedResults,
        Map<String, String> tags,
        ForkId forkId) {

    public ForkOptions {
        Objects.requireNonNull(name, "name");
        resultMode = resultMode == null ? ResultMode.AGGREGATE : resultMode;
        tags = tags == null ? Map.of() : Map.copyOf(tags);
    }

    public static ForkOptions defaults(String name) {
        return builder(name).build();
    }

    public static Builder builder(String name) { return new Builder(name); }

    public static final class Builder {
        private final String name;
        private ResultMode resultMode = ResultMode.AGGREGATE;
        private Duration retention;
        private int maxTasks = 100_000;
        private boolean includeLinkedResults;
        private Map<String, String> tags = Map.of();
        private ForkId forkId;

        private Builder(String name) { this.name = name; }

        public Builder resultMode(ResultMode m) { this.resultMode = m; return this; }
        public Builder retention(Duration r) { this.retention = r; return this; }
        public Builder maxTasks(int n) { this.maxTasks = n; return this; }
        public Builder includeLinkedResults(boolean v) { this.includeLinkedResults = v; return this; }
        public Builder tags(Map<String, String> t) { this.tags = t; return this; }
        public Builder forkId(ForkId id) { this.forkId = id; return this; }
        public ForkOptions build() {
            return new ForkOptions(name, resultMode, retention, maxTasks, includeLinkedResults, tags, forkId);
        }
    }
}
