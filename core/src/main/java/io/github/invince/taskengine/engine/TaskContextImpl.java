package io.github.invince.taskengine.engine;

import io.github.invince.taskengine.chain.ChainedEngine;
import io.github.invince.taskengine.api.Outbox;
import io.github.invince.taskengine.api.TaskType;
import io.github.invince.taskengine.model.OutboxEntry;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import io.github.invince.taskengine.api.CancellationToken;
import io.github.invince.taskengine.model.Delivery;
import io.github.invince.taskengine.api.Fork;
import io.github.invince.taskengine.api.ForkOptions;
import io.github.invince.taskengine.api.TaskContext;
import io.github.invince.taskengine.model.TaskId;
import io.github.invince.taskengine.model.ForkId;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

final class TaskContextImpl implements TaskContext {
    private final Delivery delivery;
    private final int attempt;
    private final Instant startedAt;
    private final CancellationToken token = new CancellationToken();
    private final Map<String, String> tags;
    private final EngineImpl engine;
    private final List<OutboxEntry> outboxCollected =
            new ArrayList<>();

    TaskContextImpl(EngineImpl engine, Delivery delivery) {
        this.engine = engine;
        this.delivery = delivery;
        this.attempt = delivery.effectiveAttempt();
        this.startedAt = Instant.now();
        this.tags = new HashMap<>(delivery.envelope().tags());
        token.bindOwner(Thread.currentThread());
        engine.registerToken(taskId(), token);
    }

    @Override public TaskId taskId() { return delivery.envelope().taskId(); }
    @Override public ForkId forkId() { return delivery.envelope().forkId(); }
    @Override public String typeId() { return delivery.envelope().typeId(); }
    @Override public String traceparent() { return delivery.envelope().traceparent(); }

    @Override public int attempt() { return attempt; }
    @Override public Instant submittedAt() { return delivery.envelope().submittedAt(); }
    @Override public Instant startedAt() { return startedAt; }
    @Override public Optional<Instant> deadline() { return Optional.ofNullable(delivery.envelope().deadline()); }
    @Override public CancellationToken cancellation() { return token; }

    @Override public void heartbeat() { engine.renewDelivery(delivery); }

    @Override public <R> Fork<R> forkDetached(ForkOptions options) { return engine.fork(options); }

    @Override public Map<String, String> tags() { return tags; }

    @Override
    public Outbox outbox() {
        return new Outbox() {
            @Override
            public <I, O> void enqueue(TaskType<I, O> type, I input) {
                // Fail fast at enqueue time when the delivery target is bound and
                // the type is not registered there (or here, for same-engine delivery):
                // a missing type must surface before the terminal commit, not after.
                var target = engine.outboxTargetFor(type.id());
                if ((target instanceof EngineImpl || target instanceof ChainedEngine)
                        && !target.hasType(type.id())) {
                    throw new IllegalArgumentException("outbox type not registered on target engine: " + type.id());
                }
                outboxCollected.add(new OutboxEntry(
                        UUID.randomUUID().toString(), taskId(), forkId(), type.id(), input, Instant.now(),
                        tags.get("chain.id")));
            }
        };
    }

    /** Drain collected entries for the terminal plan; discarded on retry/cancel paths. */
    List<OutboxEntry> drainOutbox() {
        var drained = List.copyOf(outboxCollected);
        outboxCollected.clear();
        return drained;
    }

    CancellationToken token() { return token; }

    void unbind() {
        token.clearOwner();
        engine.unregisterToken(taskId(), token);
    }
}
