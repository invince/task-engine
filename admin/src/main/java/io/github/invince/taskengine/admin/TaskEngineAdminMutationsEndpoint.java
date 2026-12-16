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
 * with engine, task id, action and (for discard) the reason. The endpoint has
 * no user identity of its own: put it behind your actuator security so the
 * audit line is attributable.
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
        var fork = engine.replayDeadLetter(TaskId.of(taskId));
        AUDIT.info("action=replay engine={} taskId={} newForkId={}", name, taskId, fork.id().value());
        return fork.id().value();
    }

    /** Discards a dead letter, keeping the reason for audit; returns whether one was removed. */
    @WriteOperation
    public boolean discardDeadLetter(@Selector String name, @Selector String taskId, String reason) {
        TaskEngine engine = require(name);
        engine.discardDeadLetter(TaskId.of(taskId), reason == null || reason.isBlank() ? "discarded via admin" : reason);
        AUDIT.info("action=discard engine={} taskId={} reason={}", name, taskId, reason);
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
