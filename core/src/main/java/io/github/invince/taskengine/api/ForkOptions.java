package io.github.invince.taskengine.api;

import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.model.ResultMode;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import lombok.Builder;

/**
 * Fork creation options. Null retention is resolved against engine defaults at
 * fork creation; {@code forkId} may be caller-derived from a business batch id
 * (null = system-generated UUIDv7).
 */
@Builder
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
        if (maxTasks <= 0) maxTasks = 100_000;
        tags = tags == null ? Map.of() : Map.copyOf(tags);
    }

    public static ForkOptions defaults(String name) {
        return builder().name(name).build();
    }
}
