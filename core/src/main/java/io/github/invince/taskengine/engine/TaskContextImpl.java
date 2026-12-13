package io.github.invince.taskengine.engine;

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
    private final java.util.List<io.github.invince.taskengine.model.OutboxEntry> outboxCollected =
            new java.util.ArrayList<>();

    TaskContextImpl(EngineImpl engine, Delivery delivery) {
        this.engine = engine;
        this.delivery = delivery;
        this.attempt = delivery.effectiveAttempt();
        this.startedAt = Instant.now();
        this.tags = new HashMap<>(delivery.envelope().tags());
        token.bindOwner(Thread.currentThread());
    }

    @Override public TaskId taskId() { return delivery.envelope().taskId(); }
    @Override public ForkId forkId() { return delivery.envelope().forkId(); }
    @Override public String typeId() { return delivery.envelope().typeId(); }
    @Override public int attempt() { return attempt; }
    @Override public Instant submittedAt() { return delivery.envelope().submittedAt(); }
    @Override public Instant startedAt() { return startedAt; }
    @Override public Optional<Instant> deadline() { return Optional.ofNullable(delivery.envelope().deadline()); }
    @Override public CancellationToken cancellation() { return token; }

    @Override public void heartbeat() { engine.renewDelivery(delivery); }

    @Override public <R> Fork<R> forkDetached(ForkOptions options) { return engine.fork(options); }

    @Override public Map<String, String> tags() { return tags; }

    @Override
    public io.github.invince.taskengine.api.Outbox outbox() {
        return new io.github.invince.taskengine.api.Outbox() {
            @Override
            public <I, O> void enqueue(io.github.invince.taskengine.api.TaskType<I, O> type, I input) {
                outboxCollected.add(new io.github.invince.taskengine.model.OutboxEntry(
                        java.util.UUID.randomUUID().toString(), taskId(), forkId(), type.id(), input, Instant.now()));
            }
        };
    }

    /** Drain collected entries for the terminal plan; discarded on retry/cancel paths. */
    java.util.List<io.github.invince.taskengine.model.OutboxEntry> drainOutbox() {
        var drained = java.util.List.copyOf(outboxCollected);
        outboxCollected.clear();
        return drained;
    }

    CancellationToken token() { return token; }

    void unbind() { token.clearOwner(); }
}
