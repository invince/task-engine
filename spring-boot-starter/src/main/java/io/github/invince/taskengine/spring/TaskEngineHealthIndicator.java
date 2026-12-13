package io.github.invince.taskengine.spring;

import io.github.invince.taskengine.EngineManager;
import java.util.LinkedHashMap;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;

/**
 * Actuator health for the engine ecosystem: UP when the manager can report
 * every engine's status, DOWN when status collection fails. Per-engine
 * broker counters and lifecycle flags are exposed as details (a non-empty
 * DLQ is reported, not hidden, but does not by itself fail health).
 */
public final class TaskEngineHealthIndicator implements HealthIndicator {
    private final EngineManager manager;

    public TaskEngineHealthIndicator(EngineManager manager) {
        this.manager = manager;
    }

    @Override
    public Health health() {
        try {
            var builder = Health.up();
            var engines = new LinkedHashMap<String, Object>();
            long deadLetters = 0;
            for (var status : manager.status()) {
                var detail = new LinkedHashMap<String, Object>();
                detail.put("queue", status.queue());
                detail.put("ready", status.broker().ready());
                detail.put("inFlight", status.broker().inFlight());
                detail.put("delayed", status.broker().delayed());
                detail.put("deadLetters", status.broker().deadLetters());
                detail.put("activeWorkers", status.activeWorkers());
                detail.put("paused", status.paused());
                detail.put("retiring", status.retiring());
                engines.put(status.name(), detail);
                deadLetters += status.broker().deadLetters();
            }
            builder.withDetail("engines", engines)
                    .withDetail("engineCount", engines.size())
                    .withDetail("deadLetters", deadLetters);
            return builder.build();
        } catch (RuntimeException e) {
            return Health.down(e).build();
        }
    }
}
