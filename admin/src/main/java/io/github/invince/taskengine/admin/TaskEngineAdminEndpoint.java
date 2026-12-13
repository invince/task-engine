package io.github.invince.taskengine.admin;

import io.github.invince.taskengine.EngineManager;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.model.ForkId;
import java.time.Instant;
import java.util.List;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.actuate.endpoint.annotation.Selector;

/**
 * Read-only inspection endpoint ({@code GET /actuator/taskengine/...}):
 * engine statuses, dead letters, and fork snapshots/results. There are no
 * mutating operations by design — no consume/replay/cancel from here.
 * Exposure still follows the usual actuator management configuration.
 */
@Endpoint(id = "taskengine")
public final class TaskEngineAdminEndpoint {

    public record EngineView(String name, String queue, long ready, long inFlight,
                             long delayed, long deadLetters, long activeWorkers,
                             boolean paused, boolean retiring) {}

    public record DeadLetterView(String typeId, Object payload, String errorType,
                                 String errorMessage, Instant deadAt) {}

    public record ForkView(String forkId, String state, long submitted, long pending,
                           long succeeded, long failed, long cancelled, List<Object> results) {}

    private final EngineManager manager;

    public TaskEngineAdminEndpoint(EngineManager manager) {
        this.manager = manager;
    }

    @ReadOperation
    public List<EngineView> engines() {
        return manager.status().stream().map(TaskEngineAdminEndpoint::toView).toList();
    }

    @ReadOperation
    public EngineView engine(@Selector String name) {
        TaskEngine engine = find(name);
        return engine == null ? null : toView(engine.status());
    }

    @ReadOperation
    public List<DeadLetterView> deadLetters(@Selector String name, Integer limit) {
        TaskEngine engine = find(name);
        if (engine == null) return null;
        int effective = limit == null || limit <= 0 ? 20 : limit;
        return engine.listDeadLetters(effective).stream()
                .map(d -> new DeadLetterView(d.envelope().typeId(), d.envelope().payload(),
                        d.error().type(), d.error().message(), d.deadAt()))
                .toList();
    }

    @ReadOperation
    public ForkView fork(@Selector String name, @Selector String forkId) {
        TaskEngine engine = find(name);
        if (engine == null) return null;
        var id = ForkId.of(forkId);
        var snap = engine.snapshotFork(id);
        var results = engine.forkResults(id).stream().map(r -> r.value()).toList();
        return new ForkView(id.value(), snap.state().name(), snap.submitted(), snap.pending(),
                snap.succeeded(), snap.failed(), snap.cancelled(), results);
    }

    private TaskEngine find(String name) {
        try {
            return manager.engine(name);
        } catch (IllegalArgumentException unknown) {
            return null;
        }
    }

    private static EngineView toView(io.github.invince.taskengine.api.EngineStatus status) {
        return new EngineView(status.name(), status.queue(), status.broker().ready(),
                status.broker().inFlight(), status.broker().delayed(), status.broker().deadLetters(),
                status.activeWorkers(), status.paused(), status.retiring());
    }
}
