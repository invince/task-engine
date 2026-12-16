package io.github.invince.taskengine.admin;

import io.github.invince.taskengine.EngineManager;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.engine.EngineImpl;
import io.github.invince.taskengine.model.ForkId;
import io.github.invince.taskengine.spi.MonitorEvent;
import io.github.invince.taskengine.spi.MonitorEventKind;
import io.github.invince.taskengine.spi.MonitorQuery;
import io.github.invince.taskengine.spi.MonitorSnapshot;
import io.github.invince.taskengine.spi.NoOpMonitorBackendOps;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation;
import org.springframework.boot.actuate.endpoint.annotation.Selector;

/**
 * Read-only inspection endpoint ({@code GET /actuator/taskengine/...}):
 * engine statuses, dead letters, fork snapshots/results, and the monitor
 * report (snapshot + recent events, docs/14 §6). There are no mutating
 * operations by design — no consume/replay/cancel from here.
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

    public record MonitorEventView(String taskId, String forkId, String typeId, int attempt,
                                   String kind, String errorType, String errorMessage,
                                   Instant occurredAt, Instant startedAt, long durationMs) {}

    public record MonitorCountView(String typeId, String kind, long count) {}

    public record MonitorSnapshotView(long terminal, long errors, double avgDurationMs,
                                      long maxDurationMs, List<MonitorCountView> counts) {}

    /** Monitor report for one engine (docs/14 §6): aggregate snapshot + newest-first events. */
    public record MonitorReportView(String engine, String queue, boolean monitorWired,
                                    Instant since, Instant generatedAt,
                                    MonitorSnapshotView snapshot,
                                    List<MonitorEventView> events, boolean eventsTruncated) {}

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

    /**
     * Monitor report: aggregate snapshot since {@code since} (default 24h ago)
     * plus up to {@code limit} events (default 20, capped 500), filtered by
     * {@code kind}/{@code typeId}; {@code format=summary} omits events.
     * {@code monitorWired=false} reports an unwired monitor store (zeros),
     * distinguishing it from "no events".
     */
    @ReadOperation
    public MonitorReportView monitor(@Selector String name, String since, String kind,
                                     String typeId, Integer limit, String format) {
        TaskEngine engine = find(name);
        if (engine == null) return null;
        Instant sinceInstant = parseSince(since);
        MonitorEventKind kindFilter = parseKind(kind);
        int effective = limit == null ? 20 : Math.max(1, Math.min(500, limit));
        boolean summaryOnly = "summary".equalsIgnoreCase(format);
        EngineImpl impl = engine instanceof EngineImpl e ? e : null;
        boolean wired = impl != null && !(impl.monitorOps() instanceof NoOpMonitorBackendOps);
        MonitorSnapshot snap = impl != null
                ? impl.monitorSnapshot(sinceInstant)
                : new MonitorSnapshot(engine.config().queue(), sinceInstant, Map.of(), 0, 0, 0, 0);
        List<MonitorEventView> events = new ArrayList<>();
        boolean truncated = false;
        if (!summaryOnly && wired) {
            var found = impl.monitorEvents(new MonitorQuery(null, typeId, kindFilter, sinceInstant, effective + 1));
            truncated = found.size() > effective;
            found.stream().limit(effective).map(TaskEngineAdminEndpoint::toView).forEach(events::add);
        }
        return new MonitorReportView(name, engine.config().queue(), wired, sinceInstant,
                Instant.now(), toView(snap), List.copyOf(events), truncated);
    }

    private static Instant parseSince(String since) {
        if (since == null || since.isBlank()) return Instant.now().minus(Duration.ofHours(24));
        try {
            return Instant.parse(since);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("invalid since (ISO-8601 instant expected): " + since);
        }
    }

    private static MonitorEventKind parseKind(String kind) {
        if (kind == null || kind.isBlank()) return null;
        try {
            return MonitorEventKind.valueOf(kind.trim().toUpperCase(java.util.Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("invalid kind: " + kind);
        }
    }

    private static MonitorSnapshotView toView(MonitorSnapshot s) {
        List<MonitorCountView> counts = s.countsByTypeAndKind().entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .map(e -> {
                    String[] parts = e.getKey().split("\\|", 2);
                    return new MonitorCountView(parts[0], parts.length > 1 ? parts[1] : "", e.getValue());
                })
                .sorted(Comparator.comparing(MonitorCountView::typeId).thenComparing(MonitorCountView::kind))
                .toList();
        return new MonitorSnapshotView(s.terminalCount(), s.errorCount(),
                s.avgDurationNanos() / 1_000_000.0, s.maxDurationNanos() / 1_000_000,
                counts);
    }

    private static MonitorEventView toView(MonitorEvent e) {
        return new MonitorEventView(e.taskId(), e.forkId(), e.typeId(), e.attempt(),
                e.kind().name(), e.errorType(), e.errorMessage(), e.occurredAt(), e.startedAt(),
                e.durationNanos() < 0 ? -1 : e.durationNanos() / 1_000_000);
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
