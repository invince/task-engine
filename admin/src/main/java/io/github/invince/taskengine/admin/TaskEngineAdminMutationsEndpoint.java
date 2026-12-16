package io.github.invince.taskengine.admin;

import io.github.invince.taskengine.EngineManager;
import io.github.invince.taskengine.TaskEngine;
import io.github.invince.taskengine.model.TaskId;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.actuate.endpoint.annotation.Endpoint;
import org.springframework.boot.actuate.endpoint.annotation.Selector;
import org.springframework.boot.actuate.endpoint.annotation.WriteOperation;

/**
 * Opt-in mutating Actuator endpoint ({@code POST /actuator/taskengineMutations/...}):
 * DLQ replay and discard. Registered only when
 * {@code taskengine.admin.mutations-enabled=true} (default off: the default
 * deployment stays read-only, see {@link TaskEngineAdminEndpoint}).
 *
 * <p>Every mutation is audited on the {@code taskengine.admin.audit} logger
 * with engine, task id, action, (for discard) reason, and a best-effort
 * {@code user=} identity (Spring Security principal if present, else an MDC
 * {@code user} key, else {@code anonymous}). The endpoint has no identity of
 * its own: protect it with your actuator security (see docs/04 §3.5).
 */
@Endpoint(id = "taskengineMutations")
public final class TaskEngineAdminMutationsEndpoint {
    private static final Logger AUDIT = LoggerFactory.getLogger("taskengine.admin.audit");

    private final EngineManager manager;

    public TaskEngineAdminMutationsEndpoint(EngineManager manager) {
        this.manager = manager;
    }

    /** Replays a dead letter as a fresh task (docs/04 3.4); returns the new sealed fork id. */
    @WriteOperation
    public String replayDeadLetter(@Selector String name, @Selector String taskId) {
        TaskEngine engine = require(name);
        String user = AuditIdentity.current();
        var fork = engine.replayDeadLetter(TaskId.of(taskId));
        AUDIT.info("action=replay engine={} taskId={} newForkId={} user={}",
                name, taskId, fork.id().value(), user);
        return fork.id().value();
    }

    /** Discards a dead letter, keeping the reason for audit; returns whether one was removed. */
    @WriteOperation
    public boolean discardDeadLetter(@Selector String name, @Selector String taskId, String reason) {
        TaskEngine engine = require(name);
        String user = AuditIdentity.current();
        engine.discardDeadLetter(TaskId.of(taskId), reason == null || reason.isBlank() ? "discarded via admin" : reason);
        AUDIT.info("action=discard engine={} taskId={} reason={} user={}", name, taskId, reason, user);
        return true;
    }

    /** Discarded dead letters (with reasons) for one engine. */
    @WriteOperation
    public List<String> discarded(@Selector String name, int limit) {
        TaskEngine engine = require(name);
        return engine.listDiscardedDeadLetters(limit <= 0 ? 20 : limit).stream()
                .map(d -> d.entry().envelope().taskId().value() + " | " + d.reason())
                .toList();
    }

    private TaskEngine require(String name) {
        try {
            return manager.engine(name);
        } catch (IllegalArgumentException unknown) {
            throw new IllegalArgumentException("unknown engine: " + name);
        }
    }
}
