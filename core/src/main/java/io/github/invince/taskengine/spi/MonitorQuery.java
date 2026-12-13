package io.github.invince.taskengine.spi;

import java.time.Instant;
import java.util.Objects;

/** Filter for {@link MonitorBackendOps#list}. Null fields match anything. */
public record MonitorQuery(String queue, String typeId, MonitorEventKind kind,
                           Instant since, int limit) {

    public MonitorQuery {
        if (limit <= 0) limit = 100;
        if (limit > 10_000) limit = 10_000;
    }

    public static MonitorQuery of(String queue) {
        return new MonitorQuery(queue, null, null, null, 100);
    }

    public MonitorQuery withKind(MonitorEventKind k) {
        return new MonitorQuery(queue, typeId, k, since, limit);
    }
}
